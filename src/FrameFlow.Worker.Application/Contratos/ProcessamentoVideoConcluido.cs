namespace FrameFlow.Worker.Application.Contratos;

public sealed record ProcessamentoVideoConcluido(
    Guid EventId,
    int EventVersion,
    Guid VideoUniqueCode,
    Guid UsuarioUniqueCode,
    DateTime DataOcorrencia,
    string StorageKeyZip,
    int TotalFrames,
    long TamanhoZipBytes)
{
    public const int VersaoAtual = 1;
}
