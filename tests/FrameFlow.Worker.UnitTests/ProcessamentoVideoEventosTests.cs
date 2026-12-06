using System.Text.Json;
using FrameFlow.Worker.Application.Contratos;

namespace FrameFlow.Worker.UnitTests;

public sealed class ProcessamentoVideoEventosTests
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true
    };

    [Fact]
    public void ProcessamentoVideoIniciado_Serializar_ProducesCamelCaseJson()
    {
        var evento = new ProcessamentoVideoIniciado(
            EventId: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            EventVersion: 1,
            VideoUniqueCode: Guid.Parse("22222222-2222-2222-2222-222222222222"),
            UsuarioUniqueCode: Guid.Parse("33333333-3333-3333-3333-333333333333"),
            DataOcorrencia: new DateTime(2025, 1, 15, 10, 30, 0, DateTimeKind.Utc));

        var json = JsonSerializer.Serialize(evento, JsonOptions);

        Assert.Contains("\"eventId\":", json);
        Assert.Contains("\"eventVersion\":", json);
        Assert.Contains("\"videoUniqueCode\":", json);
        Assert.Contains("\"usuarioUniqueCode\":", json);
        Assert.Contains("\"dataOcorrencia\":", json);
        Assert.DoesNotContain("\"EventId\":", json);
        Assert.DoesNotContain("EventVersion", json.Replace("eventVersion", ""));
    }

    [Fact]
    public void ProcessamentoVideoIniciado_SerializeDeserialize_PreservesValues()
    {
        var original = new ProcessamentoVideoIniciado(
            EventId: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            EventVersion: 1,
            VideoUniqueCode: Guid.Parse("22222222-2222-2222-2222-222222222222"),
            UsuarioUniqueCode: Guid.Parse("33333333-3333-3333-3333-333333333333"),
            DataOcorrencia: new DateTime(2025, 1, 15, 10, 30, 0, DateTimeKind.Utc));

        var json = JsonSerializer.Serialize(original, JsonOptions);
        var deserialized = JsonSerializer.Deserialize<ProcessamentoVideoIniciado>(json, JsonOptions);

        Assert.NotNull(deserialized);
        Assert.Equal(original.EventId, deserialized.EventId);
        Assert.Equal(original.EventVersion, deserialized.EventVersion);
        Assert.Equal(original.VideoUniqueCode, deserialized.VideoUniqueCode);
        Assert.Equal(original.UsuarioUniqueCode, deserialized.UsuarioUniqueCode);
        Assert.Equal(original.DataOcorrencia, deserialized.DataOcorrencia);
    }

    [Fact]
    public void ProcessamentoVideoConcluido_Serializar_ProducesCamelCaseJson()
    {
        var evento = new ProcessamentoVideoConcluido(
            EventId: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            EventVersion: 1,
            VideoUniqueCode: Guid.Parse("22222222-2222-2222-2222-222222222222"),
            UsuarioUniqueCode: Guid.Parse("33333333-3333-3333-3333-333333333333"),
            DataOcorrencia: new DateTime(2025, 1, 15, 10, 30, 0, DateTimeKind.Utc),
            StorageKeyZip: "33333333-3333-3333-3333-333333333333/22222222-2222-2222-2222-222222222222.zip",
            TotalFrames: 6,
            TamanhoZipBytes: 3655831);

        var json = JsonSerializer.Serialize(evento, JsonOptions);

        Assert.Contains("\"eventId\":", json);
        Assert.Contains("\"eventVersion\":", json);
        Assert.Contains("\"videoUniqueCode\":", json);
        Assert.Contains("\"usuarioUniqueCode\":", json);
        Assert.Contains("\"dataOcorrencia\":", json);
        Assert.Contains("\"storageKeyZip\":", json);
        Assert.Contains("\"totalFrames\":", json);
        Assert.Contains("\"tamanhoZipBytes\":", json);
    }

    [Fact]
    public void ProcessamentoVideoConcluido_SerializeDeserialize_PreservesValues()
    {
        var original = new ProcessamentoVideoConcluido(
            EventId: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            EventVersion: 1,
            VideoUniqueCode: Guid.Parse("22222222-2222-2222-2222-222222222222"),
            UsuarioUniqueCode: Guid.Parse("33333333-3333-3333-3333-333333333333"),
            DataOcorrencia: new DateTime(2025, 1, 15, 10, 30, 0, DateTimeKind.Utc),
            StorageKeyZip: "33333333-3333-3333-3333-333333333333/22222222-2222-2222-2222-222222222222.zip",
            TotalFrames: 6,
            TamanhoZipBytes: 3655831);

        var json = JsonSerializer.Serialize(original, JsonOptions);
        var deserialized = JsonSerializer.Deserialize<ProcessamentoVideoConcluido>(json, JsonOptions);

        Assert.NotNull(deserialized);
        Assert.Equal(original.EventId, deserialized.EventId);
        Assert.Equal(original.EventVersion, deserialized.EventVersion);
        Assert.Equal(original.VideoUniqueCode, deserialized.VideoUniqueCode);
        Assert.Equal(original.UsuarioUniqueCode, deserialized.UsuarioUniqueCode);
        Assert.Equal(original.DataOcorrencia, deserialized.DataOcorrencia);
        Assert.Equal(original.StorageKeyZip, deserialized.StorageKeyZip);
        Assert.Equal(original.TotalFrames, deserialized.TotalFrames);
        Assert.Equal(original.TamanhoZipBytes, deserialized.TamanhoZipBytes);
    }

    [Fact]
    public void ProcessamentoVideoFalhou_Serializar_ProducesCamelCaseJson()
    {
        var evento = new ProcessamentoVideoFalhou(
            EventId: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            EventVersion: 1,
            VideoUniqueCode: Guid.Parse("22222222-2222-2222-2222-222222222222"),
            UsuarioUniqueCode: Guid.Parse("33333333-3333-3333-3333-333333333333"),
            DataOcorrencia: new DateTime(2025, 1, 15, 10, 30, 0, DateTimeKind.Utc),
            CodigoErro: "DOWNLOAD_FAILED",
            MensagemErro: "Failed to download video from storage");

        var json = JsonSerializer.Serialize(evento, JsonOptions);

        Assert.Contains("\"eventId\":", json);
        Assert.Contains("\"eventVersion\":", json);
        Assert.Contains("\"videoUniqueCode\":", json);
        Assert.Contains("\"usuarioUniqueCode\":", json);
        Assert.Contains("\"dataOcorrencia\":", json);
        Assert.Contains("\"codigoErro\":", json);
        Assert.Contains("\"mensagemErro\":", json);
    }

    [Fact]
    public void ProcessamentoVideoFalhou_SerializeDeserialize_PreservesValues()
    {
        var original = new ProcessamentoVideoFalhou(
            EventId: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            EventVersion: 1,
            VideoUniqueCode: Guid.Parse("22222222-2222-2222-2222-222222222222"),
            UsuarioUniqueCode: Guid.Parse("33333333-3333-3333-3333-333333333333"),
            DataOcorrencia: new DateTime(2025, 1, 15, 10, 30, 0, DateTimeKind.Utc),
            CodigoErro: "EXTRACTION_FAILED",
            MensagemErro: "FFmpeg failed to extract frames");

        var json = JsonSerializer.Serialize(original, JsonOptions);
        var deserialized = JsonSerializer.Deserialize<ProcessamentoVideoFalhou>(json, JsonOptions);

        Assert.NotNull(deserialized);
        Assert.Equal(original.EventId, deserialized.EventId);
        Assert.Equal(original.EventVersion, deserialized.EventVersion);
        Assert.Equal(original.VideoUniqueCode, deserialized.VideoUniqueCode);
        Assert.Equal(original.UsuarioUniqueCode, deserialized.UsuarioUniqueCode);
        Assert.Equal(original.DataOcorrencia, deserialized.DataOcorrencia);
        Assert.Equal(original.CodigoErro, deserialized.CodigoErro);
        Assert.Equal(original.MensagemErro, deserialized.MensagemErro);
    }
}
