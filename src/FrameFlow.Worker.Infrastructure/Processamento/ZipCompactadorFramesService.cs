using System.IO.Compression;
using FrameFlow.Worker.Application.Interfaces;
using Microsoft.Extensions.Logging;

namespace FrameFlow.Worker.Infrastructure.Processamento;

public sealed class ZipCompactadorFramesService : ICompactadorFramesService
{
    private const string ExtensaoEsperada = ".jpg";
    private const int TamanhoBlocoLeitura = 81920;

    private readonly ILogger<ZipCompactadorFramesService> _logger;

    public ZipCompactadorFramesService(ILogger<ZipCompactadorFramesService> logger) => _logger = logger;

    public async Task CompactarAsync(
        IReadOnlyList<string> arquivosFrames,
        string caminhoArquivoZip,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(arquivosFrames);
        ArgumentException.ThrowIfNullOrWhiteSpace(caminhoArquivoZip);

        if (arquivosFrames.Count == 0)
            throw new ArgumentException("Lista de frames não pode estar vazia.", nameof(arquivosFrames));

        if (File.Exists(caminhoArquivoZip))
            throw new InvalidOperationException($"Arquivo ZIP '{caminhoArquivoZip}' já existe.");

        var arquivosOrdenados = arquivosFrames
            .OrderBy(Path.GetFileName, StringComparer.Ordinal)
            .ToList();

        ValidarArquivos(arquivosOrdenados);

        try
        {
            await using var fileStream = new FileStream(
                caminhoArquivoZip, FileMode.CreateNew, FileAccess.Write, FileShare.None, TamanhoBlocoLeitura, useAsync: true);

            using var archive = new ZipArchive(fileStream, ZipArchiveMode.Create);

            foreach (var caminho in arquivosOrdenados)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var nomeArquivo = Path.GetFileName(caminho);
                var entrada = archive.CreateEntry(nomeArquivo, CompressionLevel.Fastest);

                await using var destinoStream = entrada.Open();
                await using var sourceStream = new FileStream(
                    caminho, FileMode.Open, FileAccess.Read, FileShare.Read, TamanhoBlocoLeitura, useAsync: true);

                await sourceStream.CopyToAsync(destinoStream, TamanhoBlocoLeitura, cancellationToken);
            }

            var tamanhoZip = new FileInfo(caminhoArquivoZip).Length;
            _logger.LogInformation(
                "ZIP compactado. TotalFrames={TotalFrames} TamanhoZipBytes={TamanhoZipBytes}",
                arquivosFrames.Count, tamanhoZip);
        }
        catch
        {
            RemoverZipParcial(caminhoArquivoZip);
            throw;
        }
    }

    private static void ValidarArquivos(List<string> arquivos)
    {
        var nomesVistos = new HashSet<string>(StringComparer.Ordinal);

        foreach (var caminho in arquivos)
        {
            if (!File.Exists(caminho))
                throw new FileNotFoundException($"Arquivo de frame não encontrado: '{caminho}'.", caminho);

            var extensao = Path.GetExtension(caminho);
            if (!extensao.Equals(ExtensaoEsperada, StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException($"Extensão inválida '{extensao}': esperado '.jpg'.");

            var nome = Path.GetFileName(caminho);
            if (!nomesVistos.Add(nome))
                throw new InvalidOperationException($"Nomes de arquivo duplicados: '{nome}'.");
        }
    }

    private void RemoverZipParcial(string caminho)
    {
        try
        {
            if (File.Exists(caminho))
                File.Delete(caminho);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Falha ao remover ZIP parcial.");
        }
    }
}
