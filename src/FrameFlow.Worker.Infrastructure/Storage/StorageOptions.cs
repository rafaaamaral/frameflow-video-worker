namespace FrameFlow.Worker.Infrastructure.Storage;

public sealed class StorageOptions
{
    public const string SecaoConfiguracao = "Storage";

    public string BucketOriginal { get; set; } = "videos-original";

    public string BucketProcessado { get; set; } = "videos-processed";

    public string Region { get; set; } = "us-east-1";

    public string? ServiceUrl { get; set; }

    public bool ForcePathStyle { get; set; }

    public string? AccessKey { get; set; }

    public string? SecretKey { get; set; }

    public int TimeoutSegundos { get; set; } = 60;

    public int MaxTentativas { get; set; } = 2;

    public static bool EhValido(StorageOptions o, out string? erro)
    {
        erro = null;
        if (string.IsNullOrWhiteSpace(o.BucketOriginal))
            erro = "Storage:BucketOriginal é obrigatório.";
        else if (string.IsNullOrWhiteSpace(o.BucketProcessado))
            erro = "Storage:BucketProcessado é obrigatório.";
        else if (string.IsNullOrWhiteSpace(o.Region))
            erro = "Storage:Region é obrigatório.";
        else if (o.TimeoutSegundos <= 0)
            erro = "Storage:TimeoutSegundos deve ser maior que zero.";
        else if (o.MaxTentativas < 1)
            erro = "Storage:MaxTentativas deve ser no mínimo 1.";
        else if (!string.IsNullOrWhiteSpace(o.ServiceUrl) &&
                 !Uri.TryCreate(o.ServiceUrl, UriKind.Absolute, out _))
            erro = "Storage:ServiceUrl deve ser uma URL absoluta.";
        else if (string.IsNullOrWhiteSpace(o.AccessKey) != string.IsNullOrWhiteSpace(o.SecretKey))
            erro = "Storage:AccessKey e Storage:SecretKey devem ser informados em conjunto.";

        return erro is null;
    }
}
