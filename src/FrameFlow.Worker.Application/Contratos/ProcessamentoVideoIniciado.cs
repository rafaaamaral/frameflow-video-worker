namespace FrameFlow.Worker.Application.Contratos;

public sealed record ProcessamentoVideoIniciado(
    Guid EventId,
    int EventVersion,
    Guid VideoUniqueCode,
    Guid UsuarioUniqueCode,
    DateTime DataOcorrencia)
{
    public const int VersaoAtual = 1;
}
