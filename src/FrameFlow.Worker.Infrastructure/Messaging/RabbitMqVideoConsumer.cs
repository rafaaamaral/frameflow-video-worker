using System.Diagnostics;
using System.Text.Json;
using FrameFlow.Worker.Application.Contratos;
using FrameFlow.Worker.Application.Interfaces;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace FrameFlow.Worker.Infrastructure.Messaging;

public enum ResultadoMensagem
{
    /// <summary>Processada com sucesso: ACK.</summary>
    Sucesso,

    /// <summary>Mensagem inválida ou versão não suportada: NACK sem requeue.</summary>
    Rejeitar,

    /// <summary>Falha transitória (ex.: falha ao publicar eventos): NACK com requeue.</summary>
    Reenfileirar,

    /// <summary>Encerramento do Host: sem ACK/NACK, para permitir a reentrega.</summary>
    Reentregar
}

public sealed class RabbitMqVideoConsumer : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly RabbitMqOptions _options;
    private readonly IEventPublisher _eventPublisher;
    private readonly ILogger<RabbitMqVideoConsumer> _logger;

    public RabbitMqVideoConsumer(
        IServiceScopeFactory scopeFactory,
        IOptions<RabbitMqOptions> options,
        IEventPublisher eventPublisher,
        ILogger<RabbitMqVideoConsumer> logger)
    {
        _scopeFactory = scopeFactory;
        _options = options.Value;
        _eventPublisher = eventPublisher;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            _logger.LogInformation("Consumer RabbitMQ desabilitado (RabbitMq:Enabled=false). Nenhuma conexão será aberta.");
            return;
        }

        var intervalo = TimeSpan.FromSeconds(_options.RetryIntervalSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            IConnection? connection = null;
            IChannel? channel = null;
            try
            {
                var factory = new ConnectionFactory
                {
                    HostName = _options.HostName,
                    Port = _options.Port,
                    VirtualHost = _options.VirtualHost,
                    UserName = _options.UserName!,
                    Password = _options.Password!,
                    AutomaticRecoveryEnabled = true,
                    TopologyRecoveryEnabled = true,
                    NetworkRecoveryInterval = intervalo,
                    ConsumerDispatchConcurrency = 1
                };

                connection = await factory.CreateConnectionAsync(stoppingToken);
                channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

                await channel.ExchangeDeclareAsync(_options.Exchange, ExchangeType.Topic, durable: true,
                    autoDelete: false, cancellationToken: stoppingToken);
                await channel.QueueDeclareAsync(_options.Queue, durable: true, exclusive: false,
                    autoDelete: false, cancellationToken: stoppingToken);
                await channel.QueueBindAsync(_options.Queue, _options.Exchange, _options.RoutingKey,
                    cancellationToken: stoppingToken);
                await channel.BasicQosAsync(0, _options.PrefetchCount, false, stoppingToken);

                var consumer = new AsyncEventingBasicConsumer(channel);
                var canalAtual = channel;
                consumer.ReceivedAsync += (_, ea) => TratarEntregaAsync(canalAtual, ea, stoppingToken);

                await channel.BasicConsumeAsync(_options.Queue, autoAck: false, consumer, stoppingToken);

                _logger.LogInformation("Consumer RabbitMQ iniciado. Queue={Queue} RoutingKey={RoutingKey}",
                    _options.Queue, _options.RoutingKey);

                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "Falha na conexão com o RabbitMQ. Nova tentativa em {Intervalo}s.", _options.RetryIntervalSeconds);
            }
            finally
            {
                await LiberarAsync(channel, connection);
            }

            try
            {
                await Task.Delay(intervalo, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task TratarEntregaAsync(IChannel channel, BasicDeliverEventArgs ea, CancellationToken stoppingToken)
    {
        try
        {
            var resultado = await ProcessarMensagemAsync(ea.Body, stoppingToken);

            switch (resultado)
            {
                case ResultadoMensagem.Sucesso:
                    await channel.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
                    break;

                case ResultadoMensagem.Rejeitar:
                    // Sem DLQ até a H13: mensagens rejeitadas podem ser descartadas pelo broker.
                    await channel.BasicNackAsync(ea.DeliveryTag, false, requeue: false, stoppingToken);
                    break;

                case ResultadoMensagem.Reenfileirar:
                    await channel.BasicNackAsync(ea.DeliveryTag, false, requeue: true, stoppingToken);
                    break;

                case ResultadoMensagem.Reentregar:
                    break;
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Falha ao confirmar a mensagem. DeliveryTag={DeliveryTag}", ea.DeliveryTag);
        }
    }

    public async Task<ResultadoMensagem> ProcessarMensagemAsync(ReadOnlyMemory<byte> corpo, CancellationToken cancellationToken)
    {
        ProcessamentoVideoSolicitado? evento;
        try
        {
            evento = JsonSerializer.Deserialize<ProcessamentoVideoSolicitado>(corpo.Span, JsonOptions);
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex, "Mensagem rejeitada: JSON inválido.");
            return ResultadoMensagem.Rejeitar;
        }

        if (evento is null)
        {
            _logger.LogError("Mensagem rejeitada: corpo vazio ou nulo.");
            return ResultadoMensagem.Rejeitar;
        }

        if (evento.EventVersion != ProcessamentoVideoIniciado.VersaoAtual)
        {
            _logger.LogError("Mensagem rejeitada: EventVersion {EventVersion} não suportada.", evento.EventVersion);
            return ResultadoMensagem.Rejeitar;
        }

        var cronometro = Stopwatch.StartNew();
        var eventoIniciado = new ProcessamentoVideoIniciado(
            EventId: Guid.NewGuid(),
            EventVersion: ProcessamentoVideoIniciado.VersaoAtual,
            VideoUniqueCode: evento.VideoUniqueCode,
            UsuarioUniqueCode: evento.UsuarioUniqueCode,
            DataOcorrencia: DateTime.UtcNow);

        try
        {
            await _eventPublisher.PublishAsync(eventoIniciado, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning("Publicação do evento de início cancelada. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
            return ResultadoMensagem.Reentregar;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Falha ao publicar evento de início. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
            return ResultadoMensagem.Reenfileirar;
        }

        ResultadoProcessamentoVideo resultado;
        try
        {
            await using var escopo = _scopeFactory.CreateAsyncScope();
            var servico = escopo.ServiceProvider.GetRequiredService<IProcessamentoVideoService>();

            resultado = await servico.ProcessarAsync(evento, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning("Processamento cancelado. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
            return ResultadoMensagem.Reentregar;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Falha no processamento do vídeo. EventId={EventId} VideoUniqueCode={VideoUniqueCode} DuracaoMs={DuracaoMs}",
                evento.EventId, evento.VideoUniqueCode, cronometro.ElapsedMilliseconds);

            var eventoFalhou = new ProcessamentoVideoFalhou(
                EventId: Guid.NewGuid(),
                EventVersion: ProcessamentoVideoFalhou.VersaoAtual,
                VideoUniqueCode: evento.VideoUniqueCode,
                UsuarioUniqueCode: evento.UsuarioUniqueCode,
                DataOcorrencia: DateTime.UtcNow,
                CodigoErro: "PROCESSAMENTO_FALHOU",
                MensagemErro: "Não foi possível processar o vídeo.");

            try
            {
                await _eventPublisher.PublishAsync(eventoFalhou, cancellationToken);
                return ResultadoMensagem.Sucesso;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _logger.LogWarning("Publicação de evento de falha cancelada pelo encerramento do host.");
                return ResultadoMensagem.Reentregar;
            }
            catch (Exception pubEx)
            {
                _logger.LogError(pubEx,
                    "Falha ao publicar evento de falha de processamento. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                    evento.EventId, evento.VideoUniqueCode);
                return ResultadoMensagem.Reenfileirar;
            }
        }

        var eventoConcluido = new ProcessamentoVideoConcluido(
            EventId: Guid.NewGuid(),
            EventVersion: ProcessamentoVideoConcluido.VersaoAtual,
            VideoUniqueCode: evento.VideoUniqueCode,
            UsuarioUniqueCode: evento.UsuarioUniqueCode,
            DataOcorrencia: DateTime.UtcNow,
            StorageKeyZip: resultado.StorageKeyZip,
            TotalFrames: resultado.TotalFrames,
            TamanhoZipBytes: resultado.TamanhoZipBytes);

        try
        {
            await _eventPublisher.PublishAsync(eventoConcluido, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning("Publicação do evento de conclusão cancelada. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
            return ResultadoMensagem.Reentregar;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Falha ao publicar evento de conclusão. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
            return ResultadoMensagem.Reenfileirar;
        }

        _logger.LogInformation(
            "Vídeo processado com sucesso. EventId={EventId} VideoUniqueCode={VideoUniqueCode} StorageKeyZip={StorageKeyZip} TotalFrames={TotalFrames} TamanhoZipBytes={TamanhoZipBytes} DuracaoMs={DuracaoMs}",
            evento.EventId, evento.VideoUniqueCode, resultado.StorageKeyZip, resultado.TotalFrames, resultado.TamanhoZipBytes, cronometro.ElapsedMilliseconds);

        return ResultadoMensagem.Sucesso;
    }

    private async Task LiberarAsync(IChannel? channel, IConnection? connection)
    {
        try
        {
            if (channel is not null)
            {
                if (channel.IsOpen) await channel.CloseAsync();
                await channel.DisposeAsync();
            }
            if (connection is not null)
            {
                if (connection.IsOpen) await connection.CloseAsync();
                await connection.DisposeAsync();
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Falha ao liberar conexão/canal RabbitMQ.");
        }
    }
}
