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
    private readonly StorageOptions _options = new() { BucketOriginal = "bucket-teste", TimeoutSegundos = 5 };

    public S3StorageServiceTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, true);
    }

    private S3StorageService Criar() => new(_s3.Object,
        Microsoft.Extensions.Options.Options.Create(_options), NullLogger<S3StorageService>.Instance);

    private string Destino => Path.Combine(_dir, "video.bin");

    private static GetObjectResponse Resposta(Stream s) => new() { ResponseStream = s };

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
}
