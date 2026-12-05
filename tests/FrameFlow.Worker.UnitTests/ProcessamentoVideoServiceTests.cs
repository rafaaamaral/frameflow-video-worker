using FrameFlow.Worker.Application.Contratos;
using FrameFlow.Worker.Application.Interfaces;
using FrameFlow.Worker.Application.Options;
using FrameFlow.Worker.Application.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace FrameFlow.Worker.UnitTests;

public sealed class ProcessamentoVideoServiceTests : IDisposable
{
    private readonly string _raiz = Path.Combine(Path.GetTempPath(), "frameflow-tests-" + Guid.NewGuid().ToString("N"));
    private readonly Mock<IStorageService> _storage = new();
    private readonly Mock<IExtratorFramesService> _extrator = new();
    private readonly Mock<ICompactadorFramesService> _compactador = new();

    public ProcessamentoVideoServiceTests() => Directory.CreateDirectory(_raiz);

    public void Dispose()
    {
        if (Directory.Exists(_raiz)) Directory.Delete(_raiz, true);
    }

    private ProcessamentoVideoService CriarService() =>
        new(_storage.Object, _extrator.Object, _compactador.Object,
            Microsoft.Extensions.Options.Options.Create(new ProcessamentoVideoOptions { DiretorioTemporario = _raiz, FramesPorSegundo = 2 }),
            NullLogger<ProcessamentoVideoService>.Instance);

    private static ProcessamentoVideoSolicitado Evento(int versao = 1, string storageKey = "usuario/video.mp4") =>
        new(Guid.NewGuid(), versao, Guid.NewGuid(), Guid.NewGuid(), storageKey, "../sample.mp4", DateTime.UtcNow);

    private string[] Diretorios() => Directory.GetDirectories(_raiz);

    [Fact]
    public async Task Processar_EventoValido_RetornaResultadoComStorageKeyELimpaTemporario()
    {
        var evento = Evento();
        string? destino = null;

        _storage.Setup(s => s.BaixarVideoAsync("usuario/video.mp4", It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => { destino = c; File.WriteAllText(c, "x"); })
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), 2, It.IsAny<CancellationToken>()))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        _compactador.Setup(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<IReadOnlyList<string>, string, CancellationToken>((_, caminhoZip, _) => File.WriteAllBytes(caminhoZip, [1, 2, 3]))
            .Returns(Task.CompletedTask);

        _storage.Setup(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var resultado = await CriarService().ProcessarAsync(evento, CancellationToken.None);

        Assert.Equal($"{evento.UsuarioUniqueCode:D}/{evento.VideoUniqueCode:D}.zip", resultado.StorageKeyZip);
        Assert.Equal(1, resultado.TotalFrames);
        Assert.Equal(3, resultado.TamanhoZipBytes);
        Assert.Empty(Diretorios());
        Assert.StartsWith(_raiz, destino!);
        Assert.DoesNotContain("sample", destino!);
        Assert.DoesNotContain("..", Path.GetRelativePath(_raiz, destino!));

        _storage.Verify(s => s.BaixarVideoAsync("usuario/video.mp4", It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Once);
        _extrator.Verify(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), 2, It.IsAny<CancellationToken>()), Times.Once);
        _compactador.Verify(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Once);
        _storage.Verify(s => s.EnviarZipAsync($"{evento.UsuarioUniqueCode:D}/{evento.VideoUniqueCode:D}.zip", It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task Processar_OrdemExecucao_EDownloadExtratorCompactadorUpload()
    {
        var evento = Evento();
        var chamadas = new List<string>();

        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) =>
            {
                chamadas.Add("Download");
                File.WriteAllText(c, "x");
            })
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, double, CancellationToken>((_, _, _, _) => chamadas.Add("Extração"))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        _compactador.Setup(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<IReadOnlyList<string>, string, CancellationToken>((_, caminhoZip, _) =>
            {
                chamadas.Add("Compactação");
                File.WriteAllBytes(caminhoZip, [1, 2, 3]);
            })
            .Returns(Task.CompletedTask);

        _storage.Setup(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, _, _) => chamadas.Add("Upload"))
            .Returns(Task.CompletedTask);

        await CriarService().ProcessarAsync(evento, CancellationToken.None);

        Assert.Equal(new[] { "Download", "Extração", "Compactação", "Upload" }, chamadas);
    }

    [Fact]
    public async Task Processar_FalhaNoDownload_LancaELimpa()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new IOException("falha"));

        await Assert.ThrowsAsync<IOException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
        _extrator.VerifyNoOtherCalls();
        _compactador.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task Processar_FalhaNaExtracao_LancaELimpa()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("ffmpeg"));

        await Assert.ThrowsAsync<InvalidOperationException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
        _compactador.VerifyNoOtherCalls();
        _storage.Verify(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Processar_FalhaNaCompactacao_LancaELimpa()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        _compactador.Setup(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new IOException("compactação falhou"));

        await Assert.ThrowsAsync<IOException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
        _storage.Verify(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Processar_FalhaNoUpload_LancaELimpa()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        _compactador.Setup(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<IReadOnlyList<string>, string, CancellationToken>((_, caminhoZip, _) => File.WriteAllBytes(caminhoZip, [1, 2, 3]))
            .Returns(Task.CompletedTask);

        _storage.Setup(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new HttpRequestException("S3 falhou"));

        await Assert.ThrowsAsync<HttpRequestException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
    }

    [Fact]
    public async Task Processar_NenhumFrame_LancaELimpa()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Array.Empty<string>());

        await Assert.ThrowsAsync<InvalidOperationException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
        _compactador.VerifyNoOtherCalls();
        _storage.Verify(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Processar_ZipVazio_LancaELimpa()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        _compactador.Setup(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<IReadOnlyList<string>, string, CancellationToken>((_, caminhoZip, _) => File.WriteAllBytes(caminhoZip, []))
            .Returns(Task.CompletedTask);

        await Assert.ThrowsAsync<InvalidOperationException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
        _storage.Verify(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Processar_PropagaCancellationToken()
    {
        using var cts = new CancellationTokenSource();
        var token = cts.Token;

        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), token))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);

        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), token))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        _compactador.Setup(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), token))
            .Callback<IReadOnlyList<string>, string, CancellationToken>((_, caminhoZip, _) => File.WriteAllBytes(caminhoZip, [1, 2, 3]))
            .Returns(Task.CompletedTask);

        _storage.Setup(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), token))
            .Returns(Task.CompletedTask);

        await CriarService().ProcessarAsync(Evento(), token);

        _storage.Verify(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), token), Times.Once);
        _extrator.Verify(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), token), Times.Once);
        _compactador.Verify(c => c.CompactarAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), token), Times.Once);
        _storage.Verify(s => s.EnviarZipAsync(It.IsAny<string>(), It.IsAny<string>(), token), Times.Once);
    }

    [Fact]
    public async Task Processar_TokenCancelado_LancaELimpa()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => CriarService().ProcessarAsync(Evento(), cts.Token));

        Assert.Empty(Diretorios());
        _storage.VerifyNoOtherCalls();
        _extrator.VerifyNoOtherCalls();
        _compactador.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task Processar_EventoInvalido_Lanca()
    {
        await Assert.ThrowsAsync<ArgumentException>(() =>
            CriarService().ProcessarAsync(Evento(storageKey: " "), CancellationToken.None));
        Assert.Empty(Diretorios());
        _storage.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task Processar_VersaoNaoSuportada_Lanca()
    {
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            CriarService().ProcessarAsync(Evento(versao: 2), CancellationToken.None));
        _storage.VerifyNoOtherCalls();
    }
}
