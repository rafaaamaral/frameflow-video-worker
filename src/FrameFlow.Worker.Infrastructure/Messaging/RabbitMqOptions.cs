namespace FrameFlow.Worker.Infrastructure.Messaging;

public sealed class RabbitMqOptions
{
    public const string SecaoConfiguracao = "RabbitMq";

    public bool Enabled { get; set; }

    public string HostName { get; set; } = "localhost";

    public int Port { get; set; } = 5672;

    public string VirtualHost { get; set; } = "frameflow";

    /// <summary>Configurar por User Secrets ou variável de ambiente (RabbitMq__UserName).</summary>
    public string? UserName { get; set; }

    /// <summary>Configurar por User Secrets ou variável de ambiente (RabbitMq__Password).</summary>
    public string? Password { get; set; }

    public string Exchange { get; set; } = "frameflow.events";

    public string Queue { get; set; } = "frameflow.video.processing";

    public string RoutingKey { get; set; } = "video.processamento.solicitado";

    public ushort PrefetchCount { get; set; } = 1;

    public int RetryIntervalSeconds { get; set; } = 5;

    public static bool EhValido(RabbitMqOptions o)
    {
        if (!o.Enabled)
            return true;

        return !string.IsNullOrWhiteSpace(o.HostName)
               && o.Port is > 0 and <= 65535
               && !string.IsNullOrWhiteSpace(o.VirtualHost)
               && !string.IsNullOrWhiteSpace(o.Exchange)
               && !string.IsNullOrWhiteSpace(o.Queue)
               && !string.IsNullOrWhiteSpace(o.RoutingKey)
               && o.PrefetchCount > 0
               && o.RetryIntervalSeconds > 0
               && !string.IsNullOrWhiteSpace(o.UserName)
               && !string.IsNullOrWhiteSpace(o.Password);
    }
}
