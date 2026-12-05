using FrameFlow.Worker.Application.Contratos;
using FrameFlow.Worker.Application.Interfaces;
using FrameFlow.Worker.Application.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FrameFlow.Worker.Application.Services;

public sealed class ProcessamentoVideoService : IProcessamentoVideoService
{
    private const int VersaoSuportada = 1;
    private const string NomeArquivoVideoLocal = "video-original.bin";
    private const string NomeSubdiretorioFrames = "frames";
    private const string NomeArquivoZip = "resultado.zip";

    private readonly IStorageService _storageService;
    private readonly IExtratorFramesService _extratorFramesService;
    private readonly ICompactadorFramesService _compactadorFramesService;
    private readonly ProcessamentoVideoOptions _options;
    private readonly ILogger<ProcessamentoVideoService> _logger;

    public ProcessamentoVideoService(
        IStorageService storageService,
        IExtratorFramesService extratorFramesService,
        ICompactadorFramesService compactadorFramesService,
        IOptions<ProcessamentoVideoOptions> options,
        ILogger<ProcessamentoVideoService> logger)
    {
        _storageService = storageService;
        _extratorFramesService = extratorFramesService;
        _compactadorFramesService = compactadorFramesService;
        _options = options.Value;
        _logger = logger;
    }

    public async Task<ResultadoProcessamentoVideo> ProcessarAsync(
        ProcessamentoVideoSolicitado evento,
        CancellationToken cancellationToken)
    {
        Validar(evento);

        var raiz = string.IsNullOrWhiteSpace(_options.DiretorioTemporario)
            ? Path.GetTempPath()
            : _options.DiretorioTemporario;
        var diretorioTemporario = Path.Combine(raiz, $"frameflow-{Guid.NewGuid():N}");

        _logger.LogInformation(
            "Iniciando processamento do vídeo. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
            evento.EventId, evento.VideoUniqueCode);

        try
        {
            cancellationToken.ThrowIfCancellationRequested();

            Directory.CreateDirectory(diretorioTemporario);
            var caminhoVideo = Path.Combine(diretorioTemporario, NomeArquivoVideoLocal);
            var diretorioFrames = Path.Combine(diretorioTemporario, NomeSubdiretorioFrames);
            Directory.CreateDirectory(diretorioFrames);

            await _storageService.BaixarVideoAsync(evento.StorageKey, caminhoVideo, cancellationToken);

            var frames = await _extratorFramesService.ExtrairFramesAsync(
                caminhoVideo, diretorioFrames, _options.FramesPorSegundo, cancellationToken);

            if (frames is null || frames.Count == 0)
            {
                throw new InvalidOperationException("Nenhum frame foi gerado na extração do vídeo.");
            }

            cancellationToken.ThrowIfCancellationRequested();

            var caminhoZip = Path.Combine(diretorioTemporario, NomeArquivoZip);
            await _compactadorFramesService.CompactarAsync(frames, caminhoZip, cancellationToken);

            var infoZip = new FileInfo(caminhoZip);
            if (infoZip.Length == 0)
            {
                throw new InvalidOperationException("Arquivo ZIP gerado está vazio.");
            }

            cancellationToken.ThrowIfCancellationRequested();

            var storageKeyZip = $"{evento.UsuarioUniqueCode:D}/{evento.VideoUniqueCode:D}.zip";
            await _storageService.EnviarZipAsync(storageKeyZip, caminhoZip, cancellationToken);

            _logger.LogInformation(
                "Processamento concluído. EventId={EventId} VideoUniqueCode={VideoUniqueCode} TotalFrames={TotalFrames} StorageKeyZip={StorageKeyZip} TamanhoZipBytes={TamanhoZipBytes}",
                evento.EventId, evento.VideoUniqueCode, frames.Count, storageKeyZip, infoZip.Length);

            return new ResultadoProcessamentoVideo(storageKeyZip, frames.Count, infoZip.Length);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Falha no processamento do vídeo. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
            throw;
        }
        finally
        {
            LimparDiretorio(diretorioTemporario, evento);
        }
    }

    private static void Validar(ProcessamentoVideoSolicitado? evento)
    {
        ArgumentNullException.ThrowIfNull(evento);

        if (evento.EventVersion != VersaoSuportada)
            throw new NotSupportedException($"EventVersion {evento.EventVersion} não suportada.");

        if (evento.EventId == Guid.Empty)
            throw new ArgumentException("EventId é obrigatório.", nameof(evento));
        if (evento.VideoUniqueCode == Guid.Empty)
            throw new ArgumentException("VideoUniqueCode é obrigatório.", nameof(evento));
        if (evento.UsuarioUniqueCode == Guid.Empty)
            throw new ArgumentException("UsuarioUniqueCode é obrigatório.", nameof(evento));
        if (string.IsNullOrWhiteSpace(evento.StorageKey))
            throw new ArgumentException("StorageKey é obrigatório.", nameof(evento));
        if (string.IsNullOrWhiteSpace(evento.NomeOriginal))
            throw new ArgumentException("NomeOriginal é obrigatório.", nameof(evento));
    }

    private void LimparDiretorio(string diretorio, ProcessamentoVideoSolicitado evento)
    {
        try
        {
            if (Directory.Exists(diretorio))
                Directory.Delete(diretorio, recursive: true);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex,
                "Falha ao limpar diretório temporário. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
        }
    }
}
