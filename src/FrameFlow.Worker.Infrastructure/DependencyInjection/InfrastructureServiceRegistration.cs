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
using Microsoft.Extensions.Options;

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

        services.AddSingleton<IAmazonS3>(sp =>
            S3ClientFactory.Criar(sp.GetRequiredService<IOptions<StorageOptions>>().Value));

        services.AddSingleton<IStorageService, S3StorageService>();
        services.AddSingleton<IExtratorFramesService, FFmpegExtratorFramesService>();
        services.AddSingleton<ICompactadorFramesService, ZipCompactadorFramesService>();
        services.AddSingleton<IProcessamentoVideoService, ProcessamentoVideoService>();

        services.AddHostedService<RabbitMqVideoConsumer>();

        return services;
    }
}
