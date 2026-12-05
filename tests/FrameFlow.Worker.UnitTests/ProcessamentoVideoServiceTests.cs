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

    public ProcessamentoVideoServiceTests() => Directory.CreateDirectory(_raiz);

    public void Dispose()
    {
        if (Directory.Exists(_raiz)) Directory.Delete(_raiz, true);
    }

    private ProcessamentoVideoService CriarService() =>
        new(_storage.Object, _extrator.Object,
            Microsoft.Extensions.Options.Options.Create(new ProcessamentoVideoOptions { DiretorioTemporario = _raiz, FramesPorSegundo = 2 }),
            NullLogger<ProcessamentoVideoService>.Instance);

    private static ProcessamentoVideoSolicitado Evento(int versao = 1, string storageKey = "usuario/video.mp4") =>
        new(Guid.NewGuid(), versao, Guid.NewGuid(), Guid.NewGuid(), storageKey, "../sample.mp4", DateTime.UtcNow);

    private string[] Diretorios() => Directory.GetDirectories(_raiz);

    [Fact]
    public async Task Processar_EventoValido_RetornaFramesEMantemDiretorio()
    {
        string? destino = null;
        _storage.Setup(s => s.BaixarVideoAsync("usuario/video.mp4", It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => { destino = c; File.WriteAllText(c, "x"); })
            .Returns(Task.CompletedTask);
        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), 2, It.IsAny<CancellationToken>()))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        var resultado = await CriarService().ProcessarAsync(Evento(), CancellationToken.None);

        Assert.Single(resultado.ArquivosFrames);
        Assert.True(Directory.Exists(resultado.DiretorioTemporario));
        Assert.StartsWith(_raiz, destino);
        Assert.DoesNotContain("sample", destino!);
        Assert.DoesNotContain("..", Path.GetRelativePath(_raiz, destino!));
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

    [Fact]
    public async Task Processar_FalhaNoDownload_LimpaEPropaga()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new IOException("falha"));

        await Assert.ThrowsAsync<IOException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
        _extrator.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task Processar_FalhaNaExtracao_LimpaEPropaga()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);
        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("ffmpeg"));

        await Assert.ThrowsAsync<InvalidOperationException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
    }

    [Fact]
    public async Task Processar_NenhumFrame_LimpaELanca()
    {
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, CancellationToken>((_, c, _) => File.WriteAllText(c, "x"))
            .Returns(Task.CompletedTask);
        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Array.Empty<string>());

        await Assert.ThrowsAsync<InvalidOperationException>(() => CriarService().ProcessarAsync(Evento(), CancellationToken.None));

        Assert.Empty(Diretorios());
    }

    [Fact]
    public async Task Processar_PropagaCancellationToken()
    {
        using var cts = new CancellationTokenSource();
        var token = cts.Token;
        _storage.Setup(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), token)).Returns(Task.CompletedTask);
        _extrator.Setup(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), token))
            .ReturnsAsync((string _, string d, double _, CancellationToken _) => new[] { Path.Combine(d, "1.jpg") });

        await CriarService().ProcessarAsync(Evento(), token);

        _storage.Verify(s => s.BaixarVideoAsync(It.IsAny<string>(), It.IsAny<string>(), token), Times.Once);
        _extrator.Verify(e => e.ExtrairFramesAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<double>(), token), Times.Once);
    }

    [Fact]
    public async Task Processar_TokenCancelado_LancaELimpa()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => CriarService().ProcessarAsync(Evento(), cts.Token));

        Assert.Empty(Diretorios());
        _storage.VerifyNoOtherCalls();
    }
}
