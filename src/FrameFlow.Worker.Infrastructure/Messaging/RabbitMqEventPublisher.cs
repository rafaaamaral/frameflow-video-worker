using System.Text;
using System.Text.Json;
using FrameFlow.Worker.Application.Contratos;
using FrameFlow.Worker.Application.Interfaces;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace FrameFlow.Worker.Infrastructure.Messaging;

/// <summary>
/// Publicador de eventos para RabbitMQ com confirmação de publicação (publisher confirms).
/// Utiliza um canal independente do consumer com proteção contra concorrência.
/// Suporta exclusivamente os três eventos de processamento de vídeo.
/// Não declara filas; apenas declara o exchange de tópico para publicação.
/// </summary>
public sealed class RabbitMqEventPublisher : IEventPublisher, IAsyncDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly Func<CancellationToken, Task<IConnection>> _connectionFactory;
    private readonly RabbitMqOptions _options;
    private readonly ushort _timeoutSegundos;
    private readonly ILogger<RabbitMqEventPublisher> _logger;

    private IConnection? _connection;
    private IChannel? _channel;
    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private bool _disposed;

    public RabbitMqEventPublisher(
        Func<CancellationToken, Task<IConnection>> connectionFactory,
        IOptions<RabbitMqOptions> options,
        IOptions<PublisherOptions> publisherOptions,
        ILogger<RabbitMqEventPublisher> logger)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _options = options.Value ?? throw new ArgumentNullException(nameof(options));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        var pubOpts = publisherOptions?.Value ?? new PublisherOptions();
        _timeoutSegundos = pubOpts.TimeoutSegundos;
    }

    /// <summary>
    /// Publica um evento de forma assíncrona com confirmação de publicação (publisher confirms).
    /// O evento é confirmado apenas quando o broker reconhece a publicação.
    /// </summary>
    public async Task PublishAsync<T>(T evento, CancellationToken cancellationToken = default) where T : class
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (evento == null)
            throw new ArgumentNullException(nameof(evento));

        // Validar tipo e obter metadata usando pattern matching
        var (routingKey, eventTypeName) = GetEventMetadata(evento);

        // Timeout total: semáforo + conexão + criação de canal + publicação
        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(_timeoutSegundos));
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        try
        {
            await PublishInternalAsync(evento, eventTypeName, routingKey, linkedCts.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // Timeout do publisher (não cancelamento externo)
            throw new InvalidOperationException(
                $"Timeout ao publicar evento '{eventTypeName}' após {_timeoutSegundos}s.");
        }
    }

    /// <summary>
    /// Obtém routing key e nome do tipo de evento usando pattern matching.
    /// </summary>
    private static (string routingKey, string eventTypeName) GetEventMetadata(object evento) => evento switch
    {
        ProcessamentoVideoIniciado => ("video.processamento.iniciado", nameof(ProcessamentoVideoIniciado)),
        ProcessamentoVideoConcluido => ("video.processamento.concluido", nameof(ProcessamentoVideoConcluido)),
        ProcessamentoVideoFalhou => ("video.processamento.falhou", nameof(ProcessamentoVideoFalhou)),
        _ => throw new ArgumentException($"Tipo de evento '{evento.GetType().Name}' não é suportado pelo publisher.")
    };

    private async Task PublishInternalAsync(object evento, string eventTypeName, string routingKey, CancellationToken cancellationToken)
    {
        // Proteger todo o ciclo de publicação: semáforo → canal → publicação
        await _publishLock.WaitAsync(cancellationToken);
        try
        {
            var channel = await EnsureChannelAsync(cancellationToken);

            // Serializar evento
            var json = JsonSerializer.Serialize(evento, evento.GetType(), JsonOptions);
            var body = Encoding.UTF8.GetBytes(json);

            // Extrair EventId usando pattern matching
            var messageId = evento switch
            {
                ProcessamentoVideoIniciado e => e.EventId.ToString("N"),
                ProcessamentoVideoConcluido e => e.EventId.ToString("N"),
                ProcessamentoVideoFalhou e => e.EventId.ToString("N"),
                _ => throw new InvalidOperationException($"Evento '{eventTypeName}' não possui propriedade EventId.")
            };

            // Preparar propriedades da mensagem: Persistent = DeliveryMode.Persistent
            var properties = new BasicProperties
            {
                ContentType = "application/json",
                ContentEncoding = "utf-8",
                DeliveryMode = DeliveryModes.Persistent,
                MessageId = messageId,
                Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds())
            };

            // Publicar com mandatory=true e aguardar confirmação do broker (publisher confirms)
            // O BasicPublishAsync com CreateChannelOptions(publisherConfirmationsEnabled: true)
            // retorna apenas após broker confirmar (ACK) ou falhar (NACK/unrouted)
            await channel.BasicPublishAsync(
                exchange: _options.Exchange,
                routingKey: routingKey,
                mandatory: true,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken);

            _logger.LogInformation(
                "Evento '{EventType}' publicado e confirmado pelo broker. MessageId: {MessageId}, RoutingKey: {RoutingKey}, Tamanho: {Size} bytes",
                eventTypeName, messageId, routingKey, body.Length);
        }
        catch (OperationCanceledException ex)
        {
            _logger.LogWarning(ex, "Publicação do evento cancelada.");
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao publicar evento '{EventType}' com routing key '{RoutingKey}'", eventTypeName, routingKey);
            throw;
        }
        finally
        {
            _publishLock.Release();
        }
    }

    /// <summary>
    /// Garante que o canal está pronto com publisher confirms habilitados.
    /// Declara apenas o exchange (não declara filas; consumer faz isso).
    /// </summary>
    private async Task<IChannel> EnsureChannelAsync(CancellationToken cancellationToken)
    {
        if (_channel != null && _channel.IsOpen)
            return _channel;

        // Reconectar/recriar canal
        if (_channel != null)
        {
            try
            {
                await _channel.CloseAsync();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Erro ao fechar canal anterior.");
            }
            _channel.Dispose();
        }

        // Garantir conexão
        if (_connection == null || !_connection.IsOpen)
        {
            _connection?.Dispose();
            _connection = await _connectionFactory(cancellationToken);
        }

        // Criar novo canal com publisher confirms e tracking habilitados
        var channelOptions = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true);

        _channel = await _connection.CreateChannelAsync(channelOptions, cancellationToken);

        // Declarar exchange (durável, topic) - apenas uma vez
        await _channel.ExchangeDeclareAsync(
            exchange: _options.Exchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        _logger.LogInformation(
            "Canal RabbitMQ criado com publisher confirms habilitados. Exchange '{Exchange}' declarado (tipo: topic, durável: true)",
            _options.Exchange);

        return _channel;
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        _disposed = true;

        try
        {
            if (_channel?.IsOpen == true)
            {
                await _channel.CloseAsync();
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Erro ao fechar canal RabbitMQ no publisher.");
        }
        finally
        {
            _channel?.Dispose();

            try
            {
                if (_connection?.IsOpen == true)
                {
                    await _connection.CloseAsync();
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Erro ao fechar conexão RabbitMQ no publisher.");
            }
            finally
            {
                _connection?.Dispose();
                _publishLock?.Dispose();
            }
        }
    }
}
