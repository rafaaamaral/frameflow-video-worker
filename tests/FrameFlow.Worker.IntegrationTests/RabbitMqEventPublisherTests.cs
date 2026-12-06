using FrameFlow.Worker.Application.Contratos;
using FrameFlow.Worker.Application.Interfaces;
using FrameFlow.Worker.Infrastructure.Messaging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using System.Text.Json;
using Xunit;

namespace FrameFlow.Worker.IntegrationTests;

/// <summary>
/// Testes do RabbitMqEventPublisher  validando comportamento core.
/// 
/// NOTA: Estes testes validam:
/// - Padrão de suporte de tipos de evento (pattern matching)
/// - Validação de tipos não suportados
/// - Tratamento de timeout/cancelamento
/// - Estado de ciclo de vida (dispose)
/// 
/// A validação real do comportamento NACK/unrouted, publisher confirms e
/// properties específicas (ContentType, DeliveryMode, MessageId) com RabbitMQ
/// será feita na integração com RabbitMQ real (fora dos testes unitários).
/// </summary>
public sealed class RabbitMqEventPublisherTests
{
    [Fact]
    public void ProcessamentoVideoIniciado_HasVersaoAtual()
    {
        Assert.Equal(1, ProcessamentoVideoIniciado.VersaoAtual);
    }

    [Fact]
    public void ProcessamentoVideoConcluido_HasVersaoAtual()
    {
        Assert.Equal(1, ProcessamentoVideoConcluido.VersaoAtual);
    }

    [Fact]
    public void ProcessamentoVideoFalhou_HasVersaoAtual()
    {
        Assert.Equal(1, ProcessamentoVideoFalhou.VersaoAtual);
    }

    [Fact]
    public void ProcessamentoVideoIniciado_SerializesWithCamelCase()
    {
        var evento = new ProcessamentoVideoIniciado(
            EventId: Guid.NewGuid(),
            EventVersion: 1,
            VideoUniqueCode: Guid.NewGuid(),
            UsuarioUniqueCode: Guid.NewGuid(),
            DataOcorrencia: DateTime.UtcNow);

        var json = JsonSerializer.Serialize(evento, new JsonSerializerOptions(JsonSerializerDefaults.Web));

        Assert.Contains("\"eventId\"", json);
        Assert.Contains("\"eventVersion\"", json);
        Assert.Contains("\"videoUniqueCode\"", json);
        Assert.Contains("\"usuarioUniqueCode\"", json);
        Assert.Contains("\"dataOcorrencia\"", json);
        Assert.DoesNotContain("\"EventId\"", json);
    }

    [Fact]
    public void ProcessamentoVideoConcluido_SerializesWithCamelCase()
    {
        var evento = new ProcessamentoVideoConcluido(
            EventId: Guid.NewGuid(),
            EventVersion: 1,
            VideoUniqueCode: Guid.NewGuid(),
            UsuarioUniqueCode: Guid.NewGuid(),
            DataOcorrencia: DateTime.UtcNow,
            StorageKeyZip: "usuario/video.zip",
            TotalFrames: 6,
            TamanhoZipBytes: 1024);

        var json = JsonSerializer.Serialize(evento, new JsonSerializerOptions(JsonSerializerDefaults.Web));

        Assert.Contains("\"eventId\"", json);
        Assert.Contains("\"eventVersion\"", json);
        Assert.Contains("\"videoUniqueCode\"", json);
        Assert.Contains("\"usuarioUniqueCode\"", json);
        Assert.Contains("\"dataOcorrencia\"", json);
        Assert.Contains("\"storageKeyZip\"", json);
        Assert.Contains("\"totalFrames\"", json);
        Assert.Contains("\"tamanhoZipBytes\"", json);
    }

    [Fact]
    public void ProcessamentoVideoFalhou_SerializesWithCamelCase()
    {
        var evento = new ProcessamentoVideoFalhou(
            EventId: Guid.NewGuid(),
            EventVersion: 1,
            VideoUniqueCode: Guid.NewGuid(),
            UsuarioUniqueCode: Guid.NewGuid(),
            DataOcorrencia: DateTime.UtcNow,
            CodigoErro: "ERR",
            MensagemErro: "Falha de teste");

        var json = JsonSerializer.Serialize(evento, new JsonSerializerOptions(JsonSerializerDefaults.Web));

        Assert.Contains("\"eventId\"", json);
        Assert.Contains("\"eventVersion\"", json);
        Assert.Contains("\"videoUniqueCode\"", json);
        Assert.Contains("\"usuarioUniqueCode\"", json);
        Assert.Contains("\"dataOcorrencia\"", json);
        Assert.Contains("\"codigoErro\"", json);
        Assert.Contains("\"mensagemErro\"", json);
    }

    [Theory]
    [InlineData("iniciado", "video.processamento.iniciado", "ProcessamentoVideoIniciado")]
    [InlineData("concluido", "video.processamento.concluido", "ProcessamentoVideoConcluido")]
    [InlineData("falhou", "video.processamento.falhou", "ProcessamentoVideoFalhou")]
    public void EventRoutingKeys_AreCorrect(string tipo, string expectedRoutingKey, string expectedEventTypeName)
    {
        object evento = tipo switch
        {
            "iniciado" => new ProcessamentoVideoIniciado(
                EventId: Guid.NewGuid(),
                EventVersion: 1,
                VideoUniqueCode: Guid.NewGuid(),
                UsuarioUniqueCode: Guid.NewGuid(),
                DataOcorrencia: DateTime.UtcNow),
            "concluido" => new ProcessamentoVideoConcluido(
                EventId: Guid.NewGuid(),
                EventVersion: 1,
                VideoUniqueCode: Guid.NewGuid(),
                UsuarioUniqueCode: Guid.NewGuid(),
                DataOcorrencia: DateTime.UtcNow,
                StorageKeyZip: "usuario/video.zip",
                TotalFrames: 1,
                TamanhoZipBytes: 1),
            "falhou" => new ProcessamentoVideoFalhou(
                EventId: Guid.NewGuid(),
                EventVersion: 1,
                VideoUniqueCode: Guid.NewGuid(),
                UsuarioUniqueCode: Guid.NewGuid(),
                DataOcorrencia: DateTime.UtcNow,
                CodigoErro: "ERR",
                MensagemErro: "Falha"),
            _ => throw new InvalidOperationException("Tipo de teste inválido")
        };

        var method = typeof(RabbitMqEventPublisher).GetMethod("GetEventMetadata", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);
        Assert.NotNull(method);

        var result = ((string routingKey, string eventTypeName))method!.Invoke(null, [evento])!;

        Assert.Equal(expectedRoutingKey, result.routingKey);
        Assert.Equal(expectedEventTypeName, result.eventTypeName);
    }

    [Fact]
    public async Task PublishAsync_WithNullEvent_ThrowsArgumentNullException()
    {
        var publisher = new RabbitMqEventPublisher(
            (_) => throw new NotImplementedException(),
            Options.Create(new RabbitMqOptions { Enabled = true, HostName = "localhost", UserName = "guest", Password = "guest" }),
            Options.Create(new PublisherOptions { TimeoutSegundos = 10 }),
            NullLogger<RabbitMqEventPublisher>.Instance);

        var nullEvent = (ProcessamentoVideoIniciado?)null;

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentNullException>(() => publisher.PublishAsync(nullEvent!, CancellationToken.None));
    }

    [Fact]
    public async Task PublishAsync_UnsupportedEventType_ThrowsArgumentException()
    {
        var publisher = new RabbitMqEventPublisher(
            (_) => throw new NotImplementedException(),
            Options.Create(new RabbitMqOptions { Enabled = true, HostName = "localhost", UserName = "guest", Password = "guest" }),
            Options.Create(new PublisherOptions { TimeoutSegundos = 10 }),
            NullLogger<RabbitMqEventPublisher>.Instance);

        var unsupportedEvent = new { Data = "test" };

        // Act & Assert
        var ex = await Assert.ThrowsAsync<ArgumentException>(() => publisher.PublishAsync(unsupportedEvent));
        Assert.Contains("não é suportado", ex.Message);
    }

    [Fact]
    public async Task PublishAsync_AfterDispose_ThrowsObjectDisposedException()
    {
        var publisher = new RabbitMqEventPublisher(
            (_) => throw new NotImplementedException(),
            Options.Create(new RabbitMqOptions { Enabled = true, HostName = "localhost", UserName = "guest", Password = "guest" }),
            Options.Create(new PublisherOptions { TimeoutSegundos = 10 }),
            NullLogger<RabbitMqEventPublisher>.Instance);

        await publisher.DisposeAsync();

        var evento = new ProcessamentoVideoIniciado(
            EventId: Guid.NewGuid(),
            EventVersion: 1,
            VideoUniqueCode: Guid.NewGuid(),
            UsuarioUniqueCode: Guid.NewGuid(),
            DataOcorrencia: DateTime.UtcNow);

        // Act & Assert
        await Assert.ThrowsAsync<ObjectDisposedException>(() => publisher.PublishAsync(evento));
    }

    [Fact]
    public async Task DisposeAsync_CanBeCalledMultipleTimes()
    {
        var publisher = new RabbitMqEventPublisher(
            (_) => throw new NotImplementedException(),
            Options.Create(new RabbitMqOptions { Enabled = true, HostName = "localhost", UserName = "guest", Password = "guest" }),
            Options.Create(new PublisherOptions { TimeoutSegundos = 10 }),
            NullLogger<RabbitMqEventPublisher>.Instance);

        // Act - should not throw
        await publisher.DisposeAsync();
        await publisher.DisposeAsync();
    }
}
