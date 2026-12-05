namespace FrameFlow.Worker.Infrastructure.Processamento;

public sealed class FFmpegOptions
{
    public const string SecaoConfiguracao = "FFmpeg";

    /// <summary>
    /// Pode ser sobrescrito pela variável de ambiente FFmpeg__CaminhoExecutavel.
    /// </summary>
    public string CaminhoExecutavel { get; set; } = "ffmpeg";

    public static bool EhValido(FFmpegOptions o) => !string.IsNullOrWhiteSpace(o.CaminhoExecutavel);
}
