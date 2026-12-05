using Amazon.S3;
using Amazon.S3.Model;
using FrameFlow.Worker.Application.Interfaces;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FrameFlow.Worker.Infrastructure.Storage;

public sealed class S3StorageService : IStorageService
{
    private const int TamanhoBlocoLeitura = 81920;

    private readonly IAmazonS3 _s3;
    private readonly StorageOptions _options;
    private readonly ILogger<S3StorageService> _logger;

    public S3StorageService(IAmazonS3 s3, IOptions<StorageOptions> options, ILogger<S3StorageService> logger)
    {
        _s3 = s3;
        _options = options.Value;
        _logger = logger;
    }

    public async Task BaixarVideoAsync(string storageKey, string caminhoArquivoDestino, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storageKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(caminhoArquivoDestino);

        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(_options.TimeoutSegundos));
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        _logger.LogInformation("Iniciando download do storage. Bucket={Bucket} StorageKey={StorageKey}",
            _options.BucketOriginal, storageKey);

        try
        {
            var request = new GetObjectRequest { BucketName = _options.BucketOriginal, Key = storageKey };

            using var response = await _s3.GetObjectAsync(request, linkedCts.Token);
            await using var origem = response.ResponseStream;
            await using var destino = new FileStream(
                caminhoArquivoDestino, FileMode.Create, FileAccess.Write, FileShare.None,
                bufferSize: TamanhoBlocoLeitura, useAsync: true);

            await origem.CopyToAsync(destino, TamanhoBlocoLeitura, linkedCts.Token);
            await destino.FlushAsync(linkedCts.Token);

            _logger.LogInformation("Download concluído. Bucket={Bucket} StorageKey={StorageKey}",
                _options.BucketOriginal, storageKey);
        }
        catch (Exception ex)
        {
            RemoverArquivoParcial(caminhoArquivoDestino);

            if (ex is OperationCanceledException && timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                _logger.LogError("Timeout no download. Bucket={Bucket} StorageKey={StorageKey}",
                    _options.BucketOriginal, storageKey);
                throw new TimeoutException(
                    $"Timeout de {_options.TimeoutSegundos}s excedido no download do storage.", ex);
            }

            _logger.LogError(ex, "Falha no download. Bucket={Bucket} StorageKey={StorageKey}",
                _options.BucketOriginal, storageKey);
            throw;
        }
    }

    public async Task EnviarZipAsync(string storageKey, string caminhoArquivoZip, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storageKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(caminhoArquivoZip);

        if (!File.Exists(caminhoArquivoZip))
            throw new FileNotFoundException("Arquivo ZIP não encontrado.", caminhoArquivoZip);

        var infoArquivo = new FileInfo(caminhoArquivoZip);
        if (infoArquivo.Length == 0)
            throw new InvalidOperationException("Arquivo ZIP vazio.");

        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(_options.TimeoutSegundos));
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        _logger.LogInformation("Iniciando upload do ZIP. Bucket={Bucket} StorageKey={StorageKey} TamanhoBytes={TamanhoBytes}",
            _options.BucketProcessado, storageKey, infoArquivo.Length);

        try
        {
            await using var fileStream = new FileStream(
                caminhoArquivoZip, FileMode.Open, FileAccess.Read, FileShare.Read, TamanhoBlocoLeitura, useAsync: true);

            var request = new PutObjectRequest
            {
                BucketName = _options.BucketProcessado,
                Key = storageKey,
                InputStream = fileStream,
                ContentType = "application/zip"
            };

            await _s3.PutObjectAsync(request, linkedCts.Token);

            _logger.LogInformation("Upload concluído. Bucket={Bucket} StorageKey={StorageKey} TamanhoBytes={TamanhoBytes}",
                _options.BucketProcessado, storageKey, infoArquivo.Length);
        }
        catch (Exception ex)
        {
            if (ex is OperationCanceledException && timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                _logger.LogError("Timeout no upload. Bucket={Bucket} StorageKey={StorageKey}",
                    _options.BucketProcessado, storageKey);
                throw new TimeoutException(
                    $"Timeout de {_options.TimeoutSegundos}s excedido no upload do storage.", ex);
            }

            _logger.LogError(ex, "Falha no upload. Bucket={Bucket} StorageKey={StorageKey}",
                _options.BucketProcessado, storageKey);
            throw;
        }
    }

    private static void RemoverArquivoParcial(string caminho)
    {
        try
        {
            if (File.Exists(caminho))
                File.Delete(caminho);
        }
        catch (Exception ex)
        {
            // Falha de limpeza não mascarada: exceção original é relançada
        }
    }
}
