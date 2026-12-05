namespace FrameFlow.Worker.Application.Contratos;

/// <summary>
/// Resultado do processamento de vídeo após extração, compactação e upload.
/// Não expõe caminhos temporários.
/// </summary>
public sealed record ResultadoProcessamentoVideo(
    string StorageKeyZip,
    int TotalFrames,
    long TamanhoZipBytes);
