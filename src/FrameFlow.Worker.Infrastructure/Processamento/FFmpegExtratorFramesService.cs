using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using FrameFlow.Worker.Application.Interfaces;
using FrameFlow.Worker.Application.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FrameFlow.Worker.Infrastructure.Processamento;

public sealed class FFmpegExtratorFramesService : IExtratorFramesService
{
    private const int MaxLinhasErro = 20;
    private const int MaxCaracteresLinha = 500;
    private const string PrefixoFrame = "frame_";
    private const string PadraoArquivos = "frame_%06d.jpg";

    private readonly FFmpegOptions _ffmpegOptions;
    private readonly ProcessamentoVideoOptions _processamentoOptions;
    private readonly ILogger<FFmpegExtratorFramesService> _logger;

    public FFmpegExtratorFramesService(
        IOptions<FFmpegOptions> ffmpegOptions,
        IOptions<ProcessamentoVideoOptions> processamentoOptions,
        ILogger<FFmpegExtratorFramesService> logger)
    {
        _ffmpegOptions = ffmpegOptions.Value;
        _processamentoOptions = processamentoOptions.Value;
        _logger = logger;
    }

    public async Task<IReadOnlyList<string>> ExtrairFramesAsync(
        string caminhoVideo,
        string diretorioDestino,
        double framesPorSegundo,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(caminhoVideo);
        ArgumentException.ThrowIfNullOrWhiteSpace(diretorioDestino);

        if (double.IsNaN(framesPorSegundo) || double.IsInfinity(framesPorSegundo) || framesPorSegundo <= 0)
            throw new ArgumentOutOfRangeException(nameof(framesPorSegundo), framesPorSegundo,
                "A frequência de extração deve ser maior que zero.");

        if (!File.Exists(caminhoVideo))
            throw new FileNotFoundException("Arquivo de vídeo de entrada não encontrado.", caminhoVideo);

        cancellationToken.ThrowIfCancellationRequested();
        Directory.CreateDirectory(diretorioDestino);

        var startInfo = CriarStartInfo(caminhoVideo, diretorioDestino, framesPorSegundo);
        var timeout = TimeSpan.FromSeconds(_processamentoOptions.TimeoutSegundos);

        _logger.LogInformation("Iniciando extração de frames com FFmpeg. FramesPorSegundo={FramesPorSegundo}",
            framesPorSegundo);

        try
        {
            await ExecutarAsync(startInfo, timeout, cancellationToken);

            var arquivos = ListarFrames(diretorioDestino);
            if (arquivos.Count == 0)
                throw new InvalidOperationException("O FFmpeg não gerou nenhum frame.");

            _logger.LogInformation("Extração concluída. TotalFrames={TotalFrames}", arquivos.Count);
            return arquivos;
        }
        catch
        {
            RemoverFrames(diretorioDestino);
            throw;
        }
    }

    private ProcessStartInfo CriarStartInfo(string caminhoVideo, string diretorioDestino, double fps)
    {
        var startInfo = new ProcessStartInfo
        {
            FileName = _ffmpegOptions.CaminhoExecutavel,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            RedirectStandardInput = false
        };

        foreach (var arg in new[]
        {
            "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
            "-i", caminhoVideo,
            "-map", "0:v:0",
            "-vf", "fps=" + fps.ToString("0.########", CultureInfo.InvariantCulture),
            "-q:v", "2",
            Path.Combine(diretorioDestino, PadraoArquivos)
        })
        {
            startInfo.ArgumentList.Add(arg);
        }

        return startInfo;
    }

    private async Task ExecutarAsync(ProcessStartInfo startInfo, TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var process = new Process { StartInfo = startInfo };

        try
        {
            process.Start();
        }
        catch (Win32Exception ex)
        {
            throw new InvalidOperationException(
                $"Executável do FFmpeg não encontrado ou não pôde ser iniciado: '{startInfo.FileName}'.", ex);
        }

        var erros = new Queue<string>();
        var leituraErros = LerErrosAsync(process.StandardError, erros);
        var leituraSaida = DescartarAsync(process.StandardOutput);

        using var timeoutCts = new CancellationTokenSource(timeout);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        try
        {
            await process.WaitForExitAsync(linkedCts.Token);
        }
        catch (OperationCanceledException)
        {
            EncerrarArvore(process);
            await AguardarLeiturasAsync(leituraErros, leituraSaida);

            if (cancellationToken.IsCancellationRequested)
                throw;

            throw new TimeoutException($"Timeout de {timeout.TotalSeconds:0}s excedido na extração de frames.");
        }

        await AguardarLeiturasAsync(leituraErros, leituraSaida);

        if (process.ExitCode != 0)
        {
            string detalhe;
            lock (erros) detalhe = string.Join(Environment.NewLine, erros);
            _logger.LogError("FFmpeg finalizou com erro. ExitCode={ExitCode}", process.ExitCode);
            throw new InvalidOperationException($"FFmpeg finalizou com ExitCode {process.ExitCode}. {detalhe}");
        }
    }

    private static async Task LerErrosAsync(StreamReader reader, Queue<string> ultimasLinhas)
    {
        string? linha;
        while ((linha = await reader.ReadLineAsync()) is not null)
        {
            if (linha.Length > MaxCaracteresLinha) linha = linha[..MaxCaracteresLinha];
            lock (ultimasLinhas)
            {
                if (ultimasLinhas.Count >= MaxLinhasErro) ultimasLinhas.Dequeue();
                ultimasLinhas.Enqueue(linha);
            }
        }
    }

    private static async Task DescartarAsync(StreamReader reader)
    {
        var buffer = new char[4096];
        while (await reader.ReadAsync(buffer, 0, buffer.Length) > 0)
        {
        }
    }

    private static async Task AguardarLeiturasAsync(Task a, Task b)
    {
        try
        {
            await Task.WhenAll(a, b).WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (Exception)
        {
        }
    }

    private void EncerrarArvore(Process process)
    {
        try
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit(5000);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Falha ao encerrar o processo do FFmpeg.");
        }
    }

    private static List<string> ListarFrames(string diretorio) =>
        Directory.GetFiles(diretorio, PrefixoFrame + "*.jpg")
            .OrderBy(Path.GetFileName, StringComparer.Ordinal)
            .ToList();

    private void RemoverFrames(string diretorio)
    {
        try
        {
            foreach (var arquivo in Directory.GetFiles(diretorio, PrefixoFrame + "*.jpg"))
                File.Delete(arquivo);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Falha ao remover frames parciais.");
        }
    }
}
