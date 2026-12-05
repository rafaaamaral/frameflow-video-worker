namespace FrameFlow.Worker.Application.Contratos;

/// <summary>
/// Em caso de sucesso, o chamador é responsável por remover o DiretorioTemporario.
/// </summary>
public sealed record ResultadoExtracaoFrames(
    string DiretorioTemporario,
    IReadOnlyList<string> ArquivosFrames);
