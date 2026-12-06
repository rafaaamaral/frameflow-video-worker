namespace FrameFlow.Worker.Application.Contratos;

public sealed record ProcessamentoVideoFalhou(
    Guid EventId,
    int EventVersion,
    Guid VideoUniqueCode,
    Guid UsuarioUniqueCode,
    DateTime DataOcorrencia,
    string CodigoErro,
    string MensagemErro)
{
    public const int VersaoAtual = 1;
}
