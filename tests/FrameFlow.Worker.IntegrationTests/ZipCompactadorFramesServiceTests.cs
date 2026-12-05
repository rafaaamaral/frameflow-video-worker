using System.IO.Compression;
using FrameFlow.Worker.Application.Interfaces;
using FrameFlow.Worker.Infrastructure.Processamento;
using Microsoft.Extensions.Logging.Abstractions;

namespace FrameFlow.Worker.IntegrationTests;

public sealed class ZipCompactadorFramesServiceTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "frameflow-zip-" + Guid.NewGuid().ToString("N"));
    private readonly ICompactadorFramesService _servico;

    public ZipCompactadorFramesServiceTests()
    {
        Directory.CreateDirectory(_dir);
        _servico = new ZipCompactadorFramesService(NullLogger<ZipCompactadorFramesService>.Instance);
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, true);
    }

    private string Criar(string nome, byte[] conteudo = default!)
    {
        var caminho = Path.Combine(_dir, nome);
        File.WriteAllBytes(caminho, conteudo ?? new byte[] { 1, 2, 3, 4, 5 });
        return caminho;
    }

    [Fact]
    public async Task Compactar_FramesValidos_GeraZipComNomesOrdenados()
    {
        var frame1 = Criar("frame_000001.jpg", [10, 20, 30]);
        var frame2 = Criar("frame_000002.jpg", [40, 50, 60]);
        var frame3 = Criar("frame_000003.jpg", [70, 80, 90]);
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await _servico.CompactarAsync([frame3, frame1, frame2], caminhoZip, CancellationToken.None);

        using (var arquivo = ZipFile.OpenRead(caminhoZip))
        {
            Assert.Equal(3, arquivo.Entries.Count);
            Assert.Equal(new[] { "frame_000001.jpg", "frame_000002.jpg", "frame_000003.jpg" },
                arquivo.Entries.Select(e => e.Name).OrderBy(n => n, StringComparer.Ordinal));

            var entrada1 = arquivo.Entries[0];
            using var stream = entrada1.Open();
            var conteudo = new byte[3];
            stream.ReadExactly(conteudo);
            Assert.Equal([10, 20, 30], conteudo);
        }

        Assert.True(File.Exists(caminhoZip));
    }

    [Fact]
    public async Task Compactar_ListaVazia_Lanca()
    {
        var caminhoZip = Path.Combine(_dir, "result.zip");
        await Assert.ThrowsAsync<ArgumentException>(() =>
            _servico.CompactarAsync([], caminhoZip, CancellationToken.None));
        Assert.False(File.Exists(caminhoZip));
    }

    [Fact]
    public async Task Compactar_ArquivoInexistente_Lanca()
    {
        var frame1 = Criar("frame_000001.jpg");
        var frame2 = Path.Combine(_dir, "nao-existe.jpg");
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await Assert.ThrowsAsync<FileNotFoundException>(() =>
            _servico.CompactarAsync([frame1, frame2], caminhoZip, CancellationToken.None));
        Assert.False(File.Exists(caminhoZip));
    }

    [Theory]
    [InlineData("frame.png")]
    [InlineData("frame.jpeg")]
    [InlineData("frame.txt")]
    public async Task Compactar_ExtensaoInvalida_Lanca(string nome)
    {
        var arquivo = Criar(nome);
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            _servico.CompactarAsync([arquivo], caminhoZip, CancellationToken.None));
        Assert.False(File.Exists(caminhoZip));
    }

    [Fact]
    public async Task Compactar_NomesDuplicados_Lanca()
    {
        var arquivo = Criar("frame_000001.jpg");
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            _servico.CompactarAsync([arquivo, arquivo], caminhoZip, CancellationToken.None));
        Assert.False(File.Exists(caminhoZip));
    }

    [Fact]
    public async Task Compactar_TokenCanceladoAntes_NaoGeraZip()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var frame1 = Criar("frame_000001.jpg");
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            _servico.CompactarAsync([frame1], caminhoZip, cts.Token));

        Assert.False(File.Exists(caminhoZip));
    }

    [Fact]
    public async Task Compactar_ZipPreexistente_Lanca()
    {
        var frame = Criar("frame_000001.jpg");
        var caminhoZip = Path.Combine(_dir, "result.zip");
        File.WriteAllText(caminhoZip, "preexistente");

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            _servico.CompactarAsync([frame], caminhoZip, CancellationToken.None));
        Assert.Equal("preexistente", File.ReadAllText(caminhoZip));
    }

    [Fact]
    public async Task Compactar_NaoExcluiFramesOriginais()
    {
        var frame1 = Criar("frame_000001.jpg");
        var frame2 = Criar("frame_000002.jpg");
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await _servico.CompactarAsync([frame1, frame2], caminhoZip, CancellationToken.None);

        Assert.True(File.Exists(frame1));
        Assert.True(File.Exists(frame2));
    }

    [Fact]
    public async Task Compactar_RemoveZipEmCasoDeErro()
    {
        var frame1 = Criar("frame_000001.jpg");
        var frameInexistente = Path.Combine(_dir, "inexistente.jpg");
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await Assert.ThrowsAsync<FileNotFoundException>(() =>
            _servico.CompactarAsync([frame1, frameInexistente], caminhoZip, CancellationToken.None));

        Assert.False(File.Exists(caminhoZip));
    }

    [Fact]
    public async Task Compactar_ZipValido_VerificaFechoCorreto()
    {
        var frame1 = Criar("frame_000001.jpg", [1, 2, 3, 4, 5]);
        var frame2 = Criar("frame_000002.jpg", [6, 7, 8, 9, 10]);
        var caminhoZip = Path.Combine(_dir, "result.zip");

        await _servico.CompactarAsync([frame1, frame2], caminhoZip, CancellationToken.None);

        using var arquivo = ZipFile.OpenRead(caminhoZip);
        foreach (var entrada in arquivo.Entries)
        {
            Assert.NotNull(entrada.Name);
            Assert.EndsWith(".jpg", entrada.Name);
        }
    }
}
