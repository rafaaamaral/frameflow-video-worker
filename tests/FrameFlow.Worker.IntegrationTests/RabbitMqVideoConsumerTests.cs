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

    private static RabbitMqVideoConsumer Criar(IServiceProvider sp, RabbitMqOptions? options = null) => new(
        sp.GetRequiredService<IServiceScopeFactory>(),
        Options.Create(options ?? new RabbitMqOptions()),
        NullLogger<RabbitMqVideoConsumer>.Instance);

    private static ServiceProvider ProviderComServicoReal(string raiz)
    {
        var services = new ServiceCollection();
        services.AddSingleton(Mock.Of<IStorageService>());
        services.AddSingleton(Mock.Of<IExtratorFramesService>());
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
        var mock = new Mock<IProcessamentoVideoService>();
        mock.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .Callback<ProcessamentoVideoSolicitado, CancellationToken>((e, _) => recebido = e)
            .ReturnsAsync(new ResultadoExtracaoFrames(dir, ["a.jpg"]));
        var services = new ServiceCollection();
        services.AddScoped(_ => mock.Object);
        using var sp = services.BuildServiceProvider();

        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Sucesso, resultado);
        Assert.Equal(Guid.Parse("11111111-1111-1111-1111-111111111111"), recebido!.EventId);
        Assert.Equal(1, recebido.EventVersion);
        Assert.Equal(Guid.Parse("22222222-2222-2222-2222-222222222222"), recebido.VideoUniqueCode);
        Assert.Equal(Guid.Parse("33333333-3333-3333-3333-333333333333"), recebido.UsuarioUniqueCode);
        Assert.Equal("usuario/video.mp4", recebido.StorageKey);
        Assert.Equal("sample-5s.mp4", recebido.NomeOriginal);
        Assert.Equal(new DateTime(2025, 1, 2, 3, 4, 5, DateTimeKind.Utc), recebido.DataOcorrencia.ToUniversalTime());
        Assert.False(Directory.Exists(dir));
    }

    [Fact]
    public async Task Mensagem_JsonInvalido_Rejeita()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        Assert.Equal(ResultadoMensagem.Rejeitar,
            await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes("{nao-json"), CancellationToken.None));
    }

    [Fact]
    public async Task Mensagem_EventoInvalido_Rejeita()
    {
        using var sp = ProviderComServicoReal(Path.GetTempPath());
        var json = JsonApi.Replace("usuario/video.mp4", "");
        Assert.Equal(ResultadoMensagem.Rejeitar,
            await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(json), CancellationToken.None));
    }

    [Fact]
    public async Task Mensagem_VersaoIncompativel_Rejeita()
    {
        using var sp = ProviderComServicoReal(Path.GetTempPath());
        var json = JsonApi.Replace("\"eventVersion\": 1", "\"eventVersion\": 2");
        Assert.Equal(ResultadoMensagem.Rejeitar,
            await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(json), CancellationToken.None));
    }

    [Fact]
    public async Task Mensagem_HostCancelado_Reentrega()
    {
        using var cts = new CancellationTokenSource();
        var mock = new Mock<IProcessamentoVideoService>();
        mock.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .Returns<ProcessamentoVideoSolicitado, CancellationToken>((_, t) =>
            {
                cts.Cancel();
                t.ThrowIfCancellationRequested();
                return Task.FromResult(new ResultadoExtracaoFrames("x", ["a"]));
            });
        var services = new ServiceCollection();
        services.AddScoped(_ => mock.Object);
        using var sp = services.BuildServiceProvider();

        Assert.Equal(ResultadoMensagem.Reentregar,
            await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), cts.Token));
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
