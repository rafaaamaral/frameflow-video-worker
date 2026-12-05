namespace FrameFlow.Worker.Application.Interfaces;

public interface IStorageService
{
    Task BaixarVideoAsync(string storageKey, string caminhoArquivoDestino, CancellationToken cancellationToken);

    Task EnviarZipAsync(string storageKey, string caminhoArquivoZip, CancellationToken cancellationToken);
}
