namespace FrameFlow.Worker.Application.Interfaces;

public interface ICompactadorFramesService
{
    Task CompactarAsync(
        IReadOnlyList<string> arquivosFrames,
        string caminhoArquivoZip,
        CancellationToken cancellationToken = default);
}
