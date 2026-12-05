namespace FrameFlow.Worker.Application.Options;

public enum FormatoSaidaFrame
{
    Jpeg = 0
}

public sealed class ProcessamentoVideoOptions
{
    public const string SecaoConfiguracao = "Processamento";

    public double FramesPorSegundo { get; set; } = 1;

    public FormatoSaidaFrame FormatoSaida { get; set; } = FormatoSaidaFrame.Jpeg;

    public int TimeoutSegundos { get; set; } = 300;

    public string DiretorioTemporario { get; set; } = Path.GetTempPath();
}
