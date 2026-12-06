namespace FrameFlow.Worker.Infrastructure.Messaging;

/// <summary>
/// Opções de configuração para o publisher de eventos RabbitMQ.
/// </summary>
public sealed class PublisherOptions
{
    public const string SecaoConfiguracao = "Publisher";

    /// <summary>
    /// Timeout em segundos para aguardar confirmação de publicação.
    /// Padrão: 10 segundos.
    /// </summary>
    public ushort TimeoutSegundos { get; set; } = 10;
}
