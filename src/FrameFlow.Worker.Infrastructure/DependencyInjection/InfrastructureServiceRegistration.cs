using Amazon.S3;
using FrameFlow.Worker.Application.Interfaces;
using FrameFlow.Worker.Application.Options;
using FrameFlow.Worker.Application.Services;
using FrameFlow.Worker.Infrastructure.Messaging;
using FrameFlow.Worker.Infrastructure.Processamento;
using FrameFlow.Worker.Infrastructure.Storage;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace FrameFlow.Worker.Infrastructure.DependencyInjection;

public static class InfrastructureServiceRegistration
{
    public static IServiceCollection AddInfrastructure(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<StorageOptions>()
            .Bind(configuration.GetSection(StorageOptions.SecaoConfiguracao))
            .Validate(o => StorageOptions.EhValido(o, out _),
                "Configuração de Storage inválida: verifique BucketOriginal, Region, TimeoutSegundos, MaxTentativas, ServiceUrl e credenciais (AccessKey/SecretKey em conjunto).")
            .ValidateOnStart();

        services.AddOptions<ProcessamentoVideoOptions>()
            .Bind(configuration.GetSection(ProcessamentoVideoOptions.SecaoConfiguracao))
            .Validate(o => double.IsFinite(o.FramesPorSegundo) && o.FramesPorSegundo > 0
                           && o.TimeoutSegundos > 0
                           && Enum.IsDefined(o.FormatoSaida)
                           && !string.IsNullOrWhiteSpace(o.DiretorioTemporario),
                "Configuração de Processamento inválida: FramesPorSegundo e TimeoutSegundos devem ser maiores que zero, FormatoSaida válido e DiretorioTemporario informado.")
            .ValidateOnStart();

        services.AddOptions<FFmpegOptions>()
            .Bind(configuration.GetSection(FFmpegOptions.SecaoConfiguracao))
            .Validate(FFmpegOptions.EhValido, "Configuração de FFmpeg inválida: CaminhoExecutavel é obrigatório.")
            .ValidateOnStart();

        services.AddOptions<RabbitMqOptions>()
            .Bind(configuration.GetSection(RabbitMqOptions.SecaoConfiguracao))
            .Validate(RabbitMqOptions.EhValido,
                "Configuração de RabbitMq inválida: com Enabled=true, informe host, porta, virtual host, exchange, queue, routing key, PrefetchCount, RetryIntervalSeconds, UserName e Password.")
            .ValidateOnStart();

        services.AddOptions<PublisherOptions>()
            .Bind(configuration.GetSection(PublisherOptions.SecaoConfiguracao))
            .ValidateOnStart();

        services.AddSingleton<IAmazonS3>(sp =>
            S3ClientFactory.Criar(sp.GetRequiredService<IOptions<StorageOptions>>().Value));

        services.AddSingleton<IStorageService, S3StorageService>();
        services.AddSingleton<IExtratorFramesService, FFmpegExtratorFramesService>();
        services.AddSingleton<ICompactadorFramesService, ZipCompactadorFramesService>();
        services.AddSingleton<IProcessamentoVideoService, ProcessamentoVideoService>();

        services.AddSingleton<IEventPublisher>(sp =>
            new RabbitMqEventPublisher(
                (ct) => CreateRabbitMqConnectionAsync(sp.GetRequiredService<IOptions<RabbitMqOptions>>().Value, ct),
                sp.GetRequiredService<IOptions<RabbitMqOptions>>(),
                sp.GetRequiredService<IOptions<PublisherOptions>>(),
                sp.GetRequiredService<ILogger<RabbitMqEventPublisher>>()));

        services.AddHostedService<RabbitMqVideoConsumer>();

        return services;
    }

    private static async Task<IConnection> CreateRabbitMqConnectionAsync(RabbitMqOptions options, CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = options.HostName,
            Port = options.Port,
            VirtualHost = options.VirtualHost,
            UserName = options.UserName ?? string.Empty,
            Password = options.Password ?? string.Empty,
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(options.RetryIntervalSeconds),
            ConsumerDispatchConcurrency = 1
        };

        return await factory.CreateConnectionAsync(cancellationToken);
    }
}
