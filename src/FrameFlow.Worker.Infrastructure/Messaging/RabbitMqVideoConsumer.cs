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

    /// <summary>Mensagem inválida ou falha de processamento: NACK sem requeue.</summary>
    Rejeitar,

    /// <summary>Encerramento do Host: sem ACK/NACK, para permitir a reentrega.</summary>
    Reentregar
}

public sealed class RabbitMqVideoConsumer : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqVideoConsumer> _logger;

    public RabbitMqVideoConsumer(
        IServiceScopeFactory scopeFactory,
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqVideoConsumer> logger)
    {
        _scopeFactory = scopeFactory;
        _options = options.Value;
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
                    // TODO H11: o ACK deve ocorrer somente após a persistência do ZIP. Nesta etapa é provisório (validação da H10).
                    await channel.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
                    break;

                case ResultadoMensagem.Rejeitar:
                    // Sem DLQ até a H13: mensagens rejeitadas podem ser descartadas pelo broker.
                    await channel.BasicNackAsync(ea.DeliveryTag, false, requeue: false, stoppingToken);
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

        var cronometro = Stopwatch.StartNew();
        try
        {
            await using var escopo = _scopeFactory.CreateAsyncScope();
            var servico = escopo.ServiceProvider.GetRequiredService<IProcessamentoVideoService>();

            var resultado = await servico.ProcessarAsync(evento, cancellationToken);

            _logger.LogInformation(
                "Vídeo processado. EventId={EventId} VideoUniqueCode={VideoUniqueCode} DuracaoMs={DuracaoMs} TotalFrames={TotalFrames}",
                evento.EventId, evento.VideoUniqueCode, cronometro.ElapsedMilliseconds, resultado.ArquivosFrames.Count);

            LimparDiretorio(resultado.DiretorioTemporario, evento);
            return ResultadoMensagem.Sucesso;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning(
                "Processamento interrompido pelo encerramento do Host; a mensagem será reentregue. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
            return ResultadoMensagem.Reentregar;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Mensagem rejeitada. EventId={EventId} VideoUniqueCode={VideoUniqueCode} DuracaoMs={DuracaoMs}",
                evento.EventId, evento.VideoUniqueCode, cronometro.ElapsedMilliseconds);
            return ResultadoMensagem.Rejeitar;
        }
    }

    private void LimparDiretorio(string diretorio, ProcessamentoVideoSolicitado evento)
    {
        try
        {
            if (Directory.Exists(diretorio))
                Directory.Delete(diretorio, recursive: true);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex,
                "Falha ao limpar diretório temporário. EventId={EventId} VideoUniqueCode={VideoUniqueCode}",
                evento.EventId, evento.VideoUniqueCode);
        }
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
