using Amazon.S3;
using Amazon.S3.Model;
using FrameFlow.Worker.Infrastructure.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace FrameFlow.Worker.IntegrationTests;

public sealed class S3StorageServiceTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "frameflow-s3-" + Guid.NewGuid().ToString("N"));
    private readonly Mock<IAmazonS3> _s3 = new();
    private readonly StorageOptions _options = new() 
    { 
        BucketOriginal = "bucket-teste",
        BucketProcessado = "bucket-processado",
        TimeoutSegundos = 5 
    };

    public S3StorageServiceTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, true);
    }

    private S3StorageService Criar() => new(_s3.Object,
        Microsoft.Extensions.Options.Options.Create(_options), NullLogger<S3StorageService>.Instance);

    private string Destino => Path.Combine(_dir, "video.bin");
    private string CaminhoZip => Path.Combine(_dir, "result.zip");

    private static GetObjectResponse Resposta(Stream s) => new() { ResponseStream = s };

    // ===== Testes de Download =====

    [Fact]
    public async Task Baixar_Valido_GravaConteudoComBucketEKeyCorretos()
    {
        var conteudo = new byte[300_000];
        new Random(1).NextBytes(conteudo);
        GetObjectRequest? capturada = null;
        _s3.Setup(s => s.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .Callback<GetObjectRequest, CancellationToken>((r, _) => capturada = r)
            .ReturnsAsync(() => Resposta(new MemoryStream(conteudo)));

        await Criar().BaixarVideoAsync("usuario/video.mp4", Destino, CancellationToken.None);

        Assert.Equal(conteudo, await File.ReadAllBytesAsync(Destino));
        Assert.Equal("bucket-teste", capturada!.BucketName);
        Assert.Equal("usuario/video.mp4", capturada.Key);
    }

    [Fact]
    public async Task Baixar_FalhaNoStorage_PropagaExcecaoOriginal()
    {
        _s3.Setup(s => s.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonS3Exception("não encontrado"));

        await Assert.ThrowsAsync<AmazonS3Exception>(() =>
            Criar().BaixarVideoAsync("k", Destino, CancellationToken.None));
        Assert.False(File.Exists(Destino));
    }

    [Fact]
    public async Task Baixar_FalhaDuranteCopia_RemoveArquivoParcial()
    {
        _s3.Setup(s => s.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(() => Resposta(new StreamFalhaApos(1000)));

        await Assert.ThrowsAsync<IOException>(() =>
            Criar().BaixarVideoAsync("k", Destino, CancellationToken.None));
        Assert.False(File.Exists(Destino));
    }

    [Fact]
    public async Task Baixar_Cancelado_PropagaTokenERemoveArquivo()
    {
        using var cts = new CancellationTokenSource();
        CancellationToken recebido = default;
        _s3.Setup(s => s.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .Returns<GetObjectRequest, CancellationToken>((_, t) =>
            {
                recebido = t;
                cts.Cancel();
                t.ThrowIfCancellationRequested();
                return Task.FromResult(Resposta(new MemoryStream()));
            });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Criar().BaixarVideoAsync("k", Destino, cts.Token));

        Assert.True(recebido.CanBeCanceled);
        Assert.False(File.Exists(Destino));
    }

    private sealed class StreamFalhaApos(int limite) : Stream
    {
        private int _lidos;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_lidos >= limite) throw new IOException("conexão perdida");
            var n = Math.Min(buffer.Length, 500);
            _lidos += n;
            return ValueTask.FromResult(n);
        }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    // ===== Testes de Upload de ZIP =====

    [Fact]
    public async Task Enviar_ZipValido_UploadComBucketProcessadoEKeyCorretos()
    {
        var conteudo = new byte[50000];
        new Random(2).NextBytes(conteudo);
        File.WriteAllBytes(CaminhoZip, conteudo);
        PutObjectRequest? capturada = null;

        _s3.Setup(s => s.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Callback<PutObjectRequest, CancellationToken>((r, _) => capturada = r)
            .ReturnsAsync(new PutObjectResponse());

        await Criar().EnviarZipAsync("resultado/frames.zip", CaminhoZip, CancellationToken.None);

        Assert.NotNull(capturada);
        Assert.Equal("bucket-processado", capturada.BucketName);
        Assert.Equal("resultado/frames.zip", capturada.Key);
        Assert.Equal("application/zip", capturada.ContentType);
        Assert.True(File.Exists(CaminhoZip));
    }

    [Fact]
    public async Task Enviar_ConteudoDoZip_EhTransmitidoCorretamente()
    {
        var conteudo = new byte[10000];
        new Random(3).NextBytes(conteudo);
        File.WriteAllBytes(CaminhoZip, conteudo);
        byte[]? conteudoCapturado = null;

        _s3.Setup(s => s.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Callback<PutObjectRequest, CancellationToken>((r, _) =>
            {
                using var ms = new MemoryStream();
                r.InputStream.CopyTo(ms);
                conteudoCapturado = ms.ToArray();
            })
            .ReturnsAsync(new PutObjectResponse());

        await Criar().EnviarZipAsync("k", CaminhoZip, CancellationToken.None);

        Assert.NotNull(conteudoCapturado);
        Assert.Equal(conteudo, conteudoCapturado);
    }

    [Fact]
    public async Task Enviar_ArquivoInexistente_Lanca()
    {
        await Assert.ThrowsAsync<FileNotFoundException>(() =>
            Criar().EnviarZipAsync("k", Path.Combine(_dir, "nao-existe.zip"), CancellationToken.None));
    }

    [Fact]
    public async Task Enviar_ArquivoVazio_Lanca()
    {
        File.WriteAllText(CaminhoZip, "");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Criar().EnviarZipAsync("k", CaminhoZip, CancellationToken.None));
        Assert.True(File.Exists(CaminhoZip));
    }

    [Fact]
    public async Task Enviar_StorageKeyInvalida_Lanca()
    {
        File.WriteAllBytes(CaminhoZip, [1, 2, 3]);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            Criar().EnviarZipAsync(" ", CaminhoZip, CancellationToken.None));
    }

    [Fact]
    public async Task Enviar_FalhaNoS3_PropagaExcecaoOriginal()
    {
        File.WriteAllBytes(CaminhoZip, [1, 2, 3]);
        _s3.Setup(s => s.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonS3Exception("erro no storage"));

        await Assert.ThrowsAsync<AmazonS3Exception>(() =>
            Criar().EnviarZipAsync("k", CaminhoZip, CancellationToken.None));

        Assert.True(File.Exists(CaminhoZip));
    }

    [Fact]
    public async Task Enviar_Cancelado_PropagaTokenEPreservaZip()
    {
        using var cts = new CancellationTokenSource();
        File.WriteAllBytes(CaminhoZip, new byte[10000]);
        CancellationToken recebido = default;

        _s3.Setup(s => s.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Returns<PutObjectRequest, CancellationToken>((_, t) =>
            {
                recebido = t;
                cts.Cancel();
                t.ThrowIfCancellationRequested();
                return Task.FromResult(new PutObjectResponse());
            });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Criar().EnviarZipAsync("k", CaminhoZip, cts.Token));

        Assert.True(recebido.CanBeCanceled);
        Assert.True(File.Exists(CaminhoZip));
    }

    [Fact]
    public async Task Enviar_SobreescreverObjeto_Permitido()
    {
        File.WriteAllBytes(CaminhoZip, [1, 2, 3]);
        int chamadas = 0;

        _s3.Setup(s => s.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Callback(() => chamadas++)
            .ReturnsAsync(new PutObjectResponse());

        await Criar().EnviarZipAsync("k", CaminhoZip, CancellationToken.None);
        await Criar().EnviarZipAsync("k", CaminhoZip, CancellationToken.None);

        Assert.Equal(2, chamadas);
    }

    [Fact]
    public async Task Enviar_TimeoutInterno_LancaTimeoutExceptionDistintaDeCancelamentoExterno()
    {
        File.WriteAllBytes(CaminhoZip, [1, 2, 3]);

        // Cria options com timeout bem curto para teste rápido
        var optionsComTimeoutCurto = new StorageOptions
        {
            BucketOriginal = "bucket-teste",
            BucketProcessado = "bucket-processado",
            TimeoutSegundos = 1 // 1 segundo de timeout
        };

        var servico = new S3StorageService(_s3.Object,
            Microsoft.Extensions.Options.Options.Create(optionsComTimeoutCurto),
            NullLogger<S3StorageService>.Instance);

        // Simula timeout interno: lança OperationCanceledException quando o timeoutCts é cancelado
        _s3.Setup(s => s.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Returns(async (PutObjectRequest _, CancellationToken ct) =>
            {
                // Aguarda tempo suficiente para disparar o timeout interno (> 1s)
                await Task.Delay(2000, ct);
                return new PutObjectResponse();
            });

        var ex = await Assert.ThrowsAsync<TimeoutException>(() => 
            servico.EnviarZipAsync("k", CaminhoZip, CancellationToken.None));

        Assert.Contains("Timeout", ex.Message);
        Assert.IsAssignableFrom<OperationCanceledException>(ex.InnerException);
    }
}
