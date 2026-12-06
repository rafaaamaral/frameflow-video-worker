namespace FrameFlow.Worker.Application.Interfaces;

/// <summary>
/// Publicador de eventos para o RabbitMQ.
/// Suporta eventos de processamento de vídeo.
/// </summary>
public interface IEventPublisher
{
    /// <summary>
    /// Publica um evento de forma assíncrona.
    /// </summary>
    /// <typeparam name="T">Tipo do evento (ProcessamentoVideoIniciado, ProcessamentoVideoConcluido ou ProcessamentoVideoFalhou).</typeparam>
    /// <param name="evento">Instância do evento a publicar.</param>
    /// <param name="cancellationToken">Token para cancelamento.</param>
    /// <returns>Task representando a operação assíncrona.</returns>
    /// <exception cref="ArgumentException">Se o tipo de evento não é suportado.</exception>
    /// <exception cref="InvalidOperationException">Se falhar a publicação.</exception>
    Task PublishAsync<T>(
        T evento,
        CancellationToken cancellationToken = default)
        where T : class;
}
