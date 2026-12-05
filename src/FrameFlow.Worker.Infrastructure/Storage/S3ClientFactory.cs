using Amazon;
using Amazon.Runtime;
using Amazon.S3;

namespace FrameFlow.Worker.Infrastructure.Storage;

public static class S3ClientFactory
{
    public static IAmazonS3 Criar(StorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var temAccessKey = !string.IsNullOrWhiteSpace(options.AccessKey);
        var temSecretKey = !string.IsNullOrWhiteSpace(options.SecretKey);
        if (temAccessKey != temSecretKey)
            throw new InvalidOperationException(
                "Configuração de credenciais parcial: informe AccessKey e SecretKey juntas ou nenhuma.");

        var config = new AmazonS3Config
        {
            ForcePathStyle = options.ForcePathStyle,
            Timeout = TimeSpan.FromSeconds(options.TimeoutSegundos),
            MaxErrorRetry = Math.Max(0, options.MaxTentativas - 1),
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED
        };

        if (!string.IsNullOrWhiteSpace(options.ServiceUrl))
        {
            config.ServiceURL = options.ServiceUrl;
            config.AuthenticationRegion = options.Region;
        }
        else
        {
            config.RegionEndpoint = RegionEndpoint.GetBySystemName(options.Region);
        }

        return temAccessKey
            ? new AmazonS3Client(new BasicAWSCredentials(options.AccessKey, options.SecretKey), config)
            : new AmazonS3Client(config);
    }
}
