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
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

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

    private const string JsonApiVersaoNaoSuportada = """
        {
          "eventId": "11111111-1111-1111-1111-111111111111",
          "eventVersion": 99,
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
            sp.GetRequiredService<IEventPublisher>(),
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
        services.AddSingleton(Mock.Of<IEventPublisher>());
        return services.BuildServiceProvider();
    }

    private static ServiceProvider ProviderComMocks(
        Mock<IProcessamentoVideoService>? processamentoMock = null,
        Mock<IEventPublisher>? eventPublisherMock = null)
    {
        var services = new ServiceCollection();
        services.AddScoped(_ => (processamentoMock ?? new Mock<IProcessamentoVideoService>()).Object);
        services.AddSingleton((eventPublisherMock ?? new Mock<IEventPublisher>()).Object);
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Mensagem_ContratoDoApi_EhDesserializadaEProcessada()
    {
        ProcessamentoVideoSolicitado? recebido = null;

        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .Callback<ProcessamentoVideoSolicitado, CancellationToken>((evt, _) => recebido = evt)
            .ReturnsAsync(new ResultadoProcessamentoVideo(
                StorageKeyZip: "33333333-3333-3333-3333-333333333333/22222222-2222-2222-2222-222222222222.zip",
                TotalFrames: 5,
                TamanhoZipBytes: 1024));

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoConcluido>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

        using var spTest = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(spTest).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Sucesso, resultado);
        Assert.NotNull(recebido);
        Assert.Equal(Guid.Parse("22222222-2222-2222-2222-222222222222"), recebido!.VideoUniqueCode);
        Assert.Equal(Guid.Parse("33333333-3333-3333-3333-333333333333"), recebido.UsuarioUniqueCode);
    }

    [Fact]
    public async Task Publica_Iniciado_Antes_Do_Processamento_E_Concluido_Apos()
    {
        var ordem = new List<string>();

        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .Callback(() => ordem.Add("processamento"))
            .ReturnsAsync(new ResultadoProcessamentoVideo("u/v.zip", 6, 2048));

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>()))
            .Callback(() => ordem.Add("iniciado"))
            .Returns(Task.CompletedTask);
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoConcluido>(), It.IsAny<CancellationToken>()))
            .Callback(() => ordem.Add("concluido"))
            .Returns(Task.CompletedTask);

        using var sp = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Sucesso, resultado);
        Assert.Equal(["iniciado", "processamento", "concluido"], ordem);
    }

    [Fact]
    public async Task EventoConcluido_Usa_Dados_Reais_Do_Resultado()
    {
        var resultadoServico = new ResultadoProcessamentoVideo("usuario/video.zip", 9, 8888);
        ProcessamentoVideoConcluido? concluido = null;

        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(resultadoServico);

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoConcluido>(), It.IsAny<CancellationToken>()))
            .Callback<ProcessamentoVideoConcluido, CancellationToken>((evt, _) => concluido = evt)
            .Returns(Task.CompletedTask);

        using var sp = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Sucesso, resultado);
        Assert.NotNull(concluido);
        Assert.Equal(ProcessamentoVideoConcluido.VersaoAtual, concluido!.EventVersion);
        Assert.Equal(Guid.Parse("22222222-2222-2222-2222-222222222222"), concluido.VideoUniqueCode);
        Assert.Equal(Guid.Parse("33333333-3333-3333-3333-333333333333"), concluido.UsuarioUniqueCode);
        Assert.Equal(resultadoServico.StorageKeyZip, concluido.StorageKeyZip);
        Assert.Equal(resultadoServico.TotalFrames, concluido.TotalFrames);
        Assert.Equal(resultadoServico.TamanhoZipBytes, concluido.TamanhoZipBytes);
    }

    [Fact]
    public async Task FalhaDeProcessamento_Publica_Falhou_Com_Mensagem_Sanitizada()
    {
        ProcessamentoVideoFalhou? falhou = null;

        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("stacktrace intern/secret/path"));

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoFalhou>(), It.IsAny<CancellationToken>()))
            .Callback<ProcessamentoVideoFalhou, CancellationToken>((evt, _) => falhou = evt)
            .Returns(Task.CompletedTask);

        using var sp = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Sucesso, resultado);
        Assert.NotNull(falhou);
        Assert.Equal(ProcessamentoVideoFalhou.VersaoAtual, falhou!.EventVersion);
        Assert.Equal("PROCESSAMENTO_FALHOU", falhou.CodigoErro);
        Assert.Equal("Não foi possível processar o vídeo.", falhou.MensagemErro);

        publisher.Verify(p => p.PublishAsync(It.IsAny<ProcessamentoVideoConcluido>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Falha_Publicacao_Iniciado_Reenfileira_E_Nao_Processa()
    {
        var mockService = new Mock<IProcessamentoVideoService>(MockBehavior.Strict);
        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("falha publicação iniciado"));

        using var sp = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Reenfileirar, resultado);
        mockService.Verify(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Falha_Publicacao_Concluido_Reenfileira_E_Nao_Publica_Falhou()
    {
        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ResultadoProcessamentoVideo("u/v.zip", 5, 123));

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoConcluido>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("falha publicação concluído"));

        using var sp = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Reenfileirar, resultado);
        publisher.Verify(p => p.PublishAsync(It.IsAny<ProcessamentoVideoFalhou>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Falha_Publicacao_Falhou_Reenfileira()
    {
        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new Exception("falha real"));

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoFalhou>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("falha publicação falhou"));

        using var sp = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Reenfileirar, resultado);
    }

    [Fact]
    public async Task Mensagem_Invalida_Nao_Publica_Eventos()
    {
        var publisher = new Mock<IEventPublisher>(MockBehavior.Strict);
        var processamento = new Mock<IProcessamentoVideoService>(MockBehavior.Strict);
        using var sp = ProviderComMocks(processamento, publisher);

        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes("{ json-invalido"), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Rejeitar, resultado);
    }

    [Fact]
    public async Task VersaoNaoSuportada_Nao_Publica_Eventos()
    {
        var publisher = new Mock<IEventPublisher>(MockBehavior.Strict);
        var processamento = new Mock<IProcessamentoVideoService>(MockBehavior.Strict);
        using var sp = ProviderComMocks(processamento, publisher);

        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApiVersaoNaoSuportada), CancellationToken.None);

        Assert.Equal(ResultadoMensagem.Rejeitar, resultado);
    }

    [Fact]
    public async Task Cancelamento_Do_Host_Nao_Publica_Falhou()
    {
        var cts = new CancellationTokenSource();

        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new OperationCanceledException(cts.Token));

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>()))
            .Callback(() => cts.Cancel())
            .Returns(Task.CompletedTask);

        using var sp = ProviderComMocks(mockService, publisher);
        var resultado = await Criar(sp).ProcessarMensagemAsync(Encoding.UTF8.GetBytes(JsonApi), cts.Token);

        Assert.Equal(ResultadoMensagem.Reentregar, resultado);
        publisher.Verify(p => p.PublishAsync(It.IsAny<ProcessamentoVideoFalhou>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task Ack_Acontece_Somente_Apos_Publicacao_Confirmada()
    {
        var tcsConcluido = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var mockService = new Mock<IProcessamentoVideoService>();
        mockService.Setup(s => s.ProcessarAsync(It.IsAny<ProcessamentoVideoSolicitado>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ResultadoProcessamentoVideo("u/v.zip", 1, 1));

        var publisher = new Mock<IEventPublisher>();
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoIniciado>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        publisher.Setup(p => p.PublishAsync(It.IsAny<ProcessamentoVideoConcluido>(), It.IsAny<CancellationToken>()))
            .Returns(() => tcsConcluido.Task);

        using var sp = ProviderComMocks(mockService, publisher);
        var consumer = Criar(sp);

        var channel = new Mock<IChannel>();
        channel.Setup(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        channel.Setup(c => c.BasicNackAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);

        var ea = new BasicDeliverEventArgs(
            consumerTag: "consumer",
            deliveryTag: 10,
            redelivered: false,
            exchange: "frameflow.events",
            routingKey: "video.processamento.solicitado",
            properties: new BasicProperties(),
            body: Encoding.UTF8.GetBytes(JsonApi),
            cancellationToken: CancellationToken.None);

        var metodo = typeof(RabbitMqVideoConsumer).GetMethod("TratarEntregaAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        Assert.NotNull(metodo);

        var handlingTask = (Task)metodo!.Invoke(consumer, [channel.Object, ea, CancellationToken.None])!;

        await Task.Delay(100);
        channel.Verify(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()), Times.Never);

        tcsConcluido.SetResult();
        await handlingTask;

        channel.Verify(c => c.BasicAckAsync(10, false, It.IsAny<CancellationToken>()), Times.Once);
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
        var services = new ServiceCollection();
        services.AddSingleton(Mock.Of<IEventPublisher>());
        using var sp = services.BuildServiceProvider();
        var consumer = Criar(sp, new RabbitMqOptions { Enabled = false, HostName = "host-inexistente.invalid" });

        await consumer.StartAsync(CancellationToken.None);
        await consumer.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(3));
        await consumer.StopAsync(CancellationToken.None);

        Assert.True(consumer.ExecuteTask.IsCompletedSuccessfully);
    }
}
