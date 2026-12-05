using FrameFlow.Worker.Application.Contratos;

namespace FrameFlow.Worker.Application.Interfaces;

public interface IProcessamentoVideoService
{
    Task<ResultadoProcessamentoVideo> ProcessarAsync(
        ProcessamentoVideoSolicitado evento,
        CancellationToken cancellationToken);
}
