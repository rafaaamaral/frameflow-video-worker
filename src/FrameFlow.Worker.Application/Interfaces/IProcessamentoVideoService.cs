using FrameFlow.Worker.Application.Contratos;

namespace FrameFlow.Worker.Application.Interfaces;

public interface IProcessamentoVideoService
{
    Task<ResultadoExtracaoFrames> ProcessarAsync(
        ProcessamentoVideoSolicitado evento,
        CancellationToken cancellationToken);
}
