namespace FrameFlow.Worker.Application.Interfaces;

public interface IExtratorFramesService
{
    Task<IReadOnlyList<string>> ExtrairFramesAsync(
        string caminhoVideo,
        string diretorioDestino,
        double framesPorSegundo,
        CancellationToken cancellationToken);
}
