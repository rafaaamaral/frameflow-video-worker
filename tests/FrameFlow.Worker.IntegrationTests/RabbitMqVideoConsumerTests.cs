using System.Text;
using FrameFlow.Worker.Application.Contratos;
using FrameFlow.Worker.Application.Interfaces;
using FrameFlow.Worker.Application.Options;
using FrameFlow.Worker.Application.Services;
using FrameFlow.Worker.Infrastructure.DependencyInjection;
using FrameFlow.Worker.Infrastructure.Messaging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;

namespace FrameFlow.Worker.IntegrationTests;

public sealed class RabbitMqVideoConsumerTests
{
    private const string JsonApi = """
        {
          "eventId": "11111111-1111-1111-1111-111111111111",
          "eventVersion": 1,
          "videoUniqueCode": "22222222-2222-2222-2222-222222222222",
          "usuarioUniqueCode": "33333333-3333-3333-3333-333333333333",
          "storageKey": "usuario/video.mp4",
          "nomeOriginal": "sample-5s.mp4",
          "dataOcorrencia": "2025-01-02T03:04:05Z"
        }
        """;

    private static RabbitMqVideoConsumer Criar(IServiceProvider sp, RabbitMqOptions? options = null) =>
        new(
            sp.GetRequiredService<IServiceScopeFactory>(),
            Options.Create(options ?? new RabbitMqOptions()),
            NullLogger<RabbitMqVideoConsumer>.Instance);

    private static ServiceProvider ProviderComServicoReal(string raiz)
    {
        var services = new ServiceCollection();
        services.AddSingleton(Mock.Of<IStorageService>());
        services.AddSingleton(Mock.Of<IExtratorFramesService>());
        services.AddSingleton(Mock.Of<ICompactadorFramesService>());
        services.AddSingleton(Options.Create(new ProcessamentoVideoOptions { DiretorioTemporario = raiz }));
        services.AddSingleton(NullLogger<ProcessamentoVideoService>.Instance);
        services.AddScoped<IProcessamentoVideoService, ProcessamentoVideoService>();
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Mensagem_ContratoDoApi_EhDesserializadaEProcessada()
    {
        var dir = Path.Combine(Path.GetTempPath(), "frameflow-rmq-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        ProcessamentoVideoSolicitado? recebido = null;

        try
        {
            var sp = ProviderComServicoReal(dir);
            var processed = false;

            var mockService = new Mock<IProcessamentoVideoService>();
            mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
                .Callback<ProcessamentoVideoSolicitado, CancellationToken>((evt, _) =>
                {
                    recebido = evt;
                    processed = true;
                })
                .ReturnsAsync(new ResultadoProcessamentoVideo(
                    StorageKeyZip: "33333333-3333-3333-3333-333333333333/22222222-2222-2222-2222-222222222222.zip",
                    TotalFrames: 5,
                    TamanhoZipBytes: 1024));

            var services = new ServiceCollection();
            services.AddScoped(_ => mockService.Object);
            using var spTest = services.BuildServiceProvider();
            await Criar(spTest).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

            Assert.NotNull(recebido);
            Assert.Equal(Guid.Parse("22222222-2222-2222-2222-222222222222"), recebido!.VideoUniqueCode);
            Assert.Equal(Guid.Parse("33333333-3333-3333-3333-333333333333"), recebido!.UsuarioUniqueCode);
            Assert.True(processed);
        }
        finally
        {
            if (Directory.Exists(dir)) Directory.Delete(dir, true);
        }
    }



    [Fact]
    public void Opcoes_Padrao_SaoValidasEDesabilitadas()
    {
        var o = new RabbitMqOptions();
        Assert.False(o.Enabled);
        Assert.Equal("frameflow", o.VirtualHost);
        Assert.Equal("frameflow.events", o.Exchange);
        Assert.Equal("frameflow.video.processing", o.Queue);
        Assert.Equal("video.processamento.solicitado", o.RoutingKey);
        Assert.Equal(1, o.PrefetchCount);
        Assert.Equal(5, o.RetryIntervalSeconds);
        Assert.True(RabbitMqOptions.EhValido(o));
    }

    [Fact]
    public void Opcoes_Habilitado_ExigeCredenciais()
    {
        Assert.False(RabbitMqOptions.EhValido(new RabbitMqOptions { Enabled = true }));
        Assert.True(RabbitMqOptions.EhValido(new RabbitMqOptions { Enabled = true, UserName = "u", Password = "p" }));
        Assert.False(RabbitMqOptions.EhValido(new RabbitMqOptions { Enabled = true, UserName = "u", Password = "p", PrefetchCount = 0 }));
    }

    [Fact]
    public void Opcoes_ViaConfiguracao_Habilitado_SemCredenciais_Falha()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["RabbitMq:Enabled"] = "true"
        }).Build();
        using var sp = new ServiceCollection().AddInfrastructure(config).BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() => sp.GetRequiredService<IOptions<RabbitMqOptions>>().Value);
    }

    [Fact]
    public async Task ConsumerDesabilitado_NaoConectaEFinaliza()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        var consumer = Criar(sp, new RabbitMqOptions { Enabled = false, HostName = "host-inexistente.invalid" });

        await consumer.StartAsync(CancellationToken.None);
        await consumer.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(3));
        await consumer.StopAsync(CancellationToken.None);

        Assert.True(consumer.ExecuteTask.IsCompletedSuccessfully);
    }
}
