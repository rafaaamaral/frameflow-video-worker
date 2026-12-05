namespace FrameFlow.Worker.Application.Contratos;

public sealed record ProcessamentoVideoSolicitado(
    Guid EventId,
    int EventVersion,
    Guid VideoUniqueCode,
    Guid UsuarioUniqueCode,
    string StorageKey,
    string NomeOriginal,
    DateTime DataOcorrencia);
