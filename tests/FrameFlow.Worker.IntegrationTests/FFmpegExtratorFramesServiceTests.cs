using System.Diagnostics;
using FrameFlow.Worker.Application.Options;
using FrameFlow.Worker.Infrastructure.DependencyInjection;
using FrameFlow.Worker.Infrastructure.Processamento;
using FrameFlow.Worker.Infrastructure.Storage;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace FrameFlow.Worker.IntegrationTests;

/// <summary>
/// Executa somente quando FRAMEFLOW_FFMPEG_TESTS=1. O executável pode ser informado em FFMPEG_PATH.
/// </summary>
public sealed class FFmpegFactAttribute : FactAttribute
{
    public FFmpegFactAttribute()
    {
        Skip = Environment.GetEnvironmentVariable("FRAMEFLOW_FFMPEG_TESTS") == "1"
            ? null
            : "Defina FRAMEFLOW_FFMPEG_TESTS=1 para executar testes com FFmpeg real.";
    }
}

public sealed class FFmpegExtratorFramesServiceTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "frameflow-ff-" + Guid.NewGuid().ToString("N"));
    private static string Ffmpeg => Environment.GetEnvironmentVariable("FFMPEG_PATH") ?? "ffmpeg";

    public FFmpegExtratorFramesServiceTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, true);
    }

    private static FFmpegExtratorFramesService Criar(string executavel, int timeout = 30) => new(
        Options.Create(new FFmpegOptions { CaminhoExecutavel = executavel }),
        Options.Create(new ProcessamentoVideoOptions { TimeoutSegundos = timeout }),
        NullLogger<FFmpegExtratorFramesService>.Instance);

    private string Saida => Path.Combine(_dir, "frames");

    private string CriarArquivo(string nome, string conteudo = "x")
    {
        var caminho = Path.Combine(_dir, nome);
        File.WriteAllText(caminho, conteudo);
        return caminho;
    }

    [Fact]
    public async Task Extrair_ArquivoInexistente_Lanca()
    {
        await Assert.ThrowsAsync<FileNotFoundException>(() =>
            Criar("ffmpeg").ExtrairFramesAsync(Path.Combine(_dir, "nao-existe.bin"), Saida, 1, CancellationToken.None));
    }

    [Fact]
    public async Task Extrair_ExecutavelInexistente_Lanca()
    {
        var video = CriarArquivo("video.bin");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Criar(Path.Combine(_dir, "ffmpeg-inexistente.exe")).ExtrairFramesAsync(video, Saida, 1, CancellationToken.None));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(double.NaN)]
    [InlineData(double.PositiveInfinity)]
    public async Task Extrair_FrequenciaInvalida_Lanca(double fps)
    {
        var video = CriarArquivo("video.bin");
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            Criar("ffmpeg").ExtrairFramesAsync(video, Saida, fps, CancellationToken.None));
    }

    [Fact]
    public async Task Extrair_TokenCancelado_LancaOperationCanceled()
    {
        var video = CriarArquivo("video.bin");
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Criar("ffmpeg").ExtrairFramesAsync(video, Saida, 1, cts.Token));
    }

    [Fact]
    public void Opcoes_Invalidas_FalhamNaValidacao()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Processamento:FramesPorSegundo"] = "0",
            ["FFmpeg:CaminhoExecutavel"] = " "
        }).Build();
        using var sp = new ServiceCollection().AddInfrastructure(config).BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() => sp.GetRequiredService<IOptions<ProcessamentoVideoOptions>>().Value);
        Assert.Throws<OptionsValidationException>(() => sp.GetRequiredService<IOptions<FFmpegOptions>>().Value);
    }

    [Fact]
    public void Opcoes_Padrao_SaoValidas()
    {
        var config = new ConfigurationBuilder().Build();
        using var sp = new ServiceCollection().AddInfrastructure(config).BuildServiceProvider();

        var p = sp.GetRequiredService<IOptions<ProcessamentoVideoOptions>>().Value;
        Assert.Equal(1, p.FramesPorSegundo);
        Assert.Equal(300, p.TimeoutSegundos);
        Assert.Equal("ffmpeg", sp.GetRequiredService<IOptions<FFmpegOptions>>().Value.CaminhoExecutavel);
        Assert.Equal("videos-original", sp.GetRequiredService<IOptions<StorageOptions>>().Value.BucketOriginal);
    }

    private async Task<string> GerarVideoBinAsync(int segundos)
    {
        var destino = Path.Combine(_dir, "video.bin");
        var psi = new ProcessStartInfo(Ffmpeg) { UseShellExecute = false, CreateNoWindow = true, RedirectStandardError = true };
        foreach (var a in new[] { "-nostdin", "-loglevel", "error", "-y", "-f", "lavfi", "-i",
                     $"testsrc=duration={segundos}:size=160x120:rate=10", "-pix_fmt", "yuv420p", "-f", "mp4", destino })
            psi.ArgumentList.Add(a);
        using var p = Process.Start(psi)!;
        var erro = p.StandardError.ReadToEndAsync();
        await p.WaitForExitAsync();
        Assert.True(p.ExitCode == 0, await erro);
        return destino;
    }

    [FFmpegFact]
    [Trait("Category", "FFmpeg")]
    public async Task FFmpegReal_VideoValido_GeraFramesOrdenados()
    {
        var video = await GerarVideoBinAsync(3);

        var frames = await Criar(Ffmpeg).ExtrairFramesAsync(video, Saida, 1, CancellationToken.None);

        Assert.Equal(3, frames.Count);
        Assert.All(frames, f => Assert.EndsWith(".jpg", f));
        Assert.Equal(frames.OrderBy(Path.GetFileName, StringComparer.Ordinal).ToList(), frames);
        Assert.All(frames, f => Assert.True(new FileInfo(f).Length > 0));
    }

    [FFmpegFact]
    [Trait("Category", "FFmpeg")]
    public async Task FFmpegReal_FrequenciaMaior_GeraMaisFrames()
    {
        var video = await GerarVideoBinAsync(2);

        var frames = await Criar(Ffmpeg).ExtrairFramesAsync(video, Saida, 2, CancellationToken.None);

        Assert.Equal(4, frames.Count);
    }

    [FFmpegFact]
    [Trait("Category", "FFmpeg")]
    public async Task FFmpegReal_VideoInvalido_LancaESemFrames()
    {
        var video = CriarArquivo("video.bin", "isto não é um vídeo");

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Criar(Ffmpeg).ExtrairFramesAsync(video, Saida, 1, CancellationToken.None));

        Assert.Empty(Directory.GetFiles(Saida));
    }
}
