# frameflow-video-worker
Worker .NET 10 do FrameFlow: consome pedidos de processamento de vídeo do RabbitMQ, baixa o vídeo original do storage S3 (SeaweedFS) e extrai frames JPEG com FFmpeg.

> Status: H10 concluída (consumo, download e extração). ZIP e persistência dos frames ficam para a H11.

## Objetivo e responsabilidades

- Consumir o evento `ProcessamentoVideoSolicitado` publicado pelo Video API.
- Baixar o vídeo original do storage S3 compatível (SeaweedFS ou AWS S3) para um arquivo temporário, em streaming.
- Extrair frames JPEG com FFmpeg na frequência configurada.
- Registrar o resultado e limpar os arquivos temporários.
- **Não** acessa o banco do Video API (PostgreSQL).

## Arquitetura e estrutura

Arquitetura hexagonal, com services como casos de uso (sem CQRS, MediatR ou AutoMapper).

| Projeto | Responsabilidade |
|---|---|
| `src/FrameFlow.Worker.Domain` | Reservado ao domínio (sem entidades nesta etapa). |
| `src/FrameFlow.Worker.Application` | Contrato `ProcessamentoVideoSolicitado`, interfaces (`IStorageService`, `IExtratorFramesService`, `IProcessamentoVideoService`), `ProcessamentoVideoService` e `ProcessamentoVideoOptions`. |
| `src/FrameFlow.Worker.Infrastructure` | `S3StorageService`/`S3ClientFactory` (AWSSDK.S3), `FFmpegExtratorFramesService` (Process), `RabbitMqVideoConsumer` (RabbitMQ.Client 7) e o registro de DI. |
| `src/FrameFlow.Worker.Host` | Worker Service, configuração e ponto de entrada. |
| `tests/FrameFlow.Worker.UnitTests` | Testes do caso de uso (xUnit + Moq). |
| `tests/FrameFlow.Worker.IntegrationTests` | Testes de S3, FFmpeg, RabbitMQ e DI. |

Fluxo: `Video API -> RabbitMQ -> Worker -> SeaweedFS -> FFmpeg`.

## Pré-requisitos

- .NET SDK 10.
- FFmpeg acessível no `PATH` (ou caminho informado em `FFmpeg:CaminhoExecutavel`).
- RabbitMQ e SeaweedFS (S3 em `http://localhost:8333`) para o fluxo integrado.

## Configuração local

Credenciais **nunca** ficam nos arquivos versionados. Use User Secrets (o Host já possui `UserSecretsId`):

```powershell
cd src\FrameFlow.Worker.Host
dotnet user-secrets set "Storage:AccessKey" "<access-key>"
dotnet user-secrets set "Storage:SecretKey" "<secret-key>"
dotnet user-secrets set "RabbitMq:UserName" "<usuario>"
dotnet user-secrets set "RabbitMq:Password" "<senha>"
dotnet user-secrets set "RabbitMq:Enabled" "true"
```

Alternativa: variáveis de ambiente com `__`, por exemplo `Storage__AccessKey`, `RabbitMq__Password`, `FFmpeg__CaminhoExecutavel`.

### appsettings.json

| Seção | Chaves (padrão) |
|---|---|
| `Storage` | `BucketOriginal` (`videos-original`), `Region` (`us-east-1`), `ServiceUrl`, `ForcePathStyle`, `AccessKey`, `SecretKey`, `TimeoutSegundos` (60), `MaxTentativas` (2) |
| `Processamento` | `FramesPorSegundo` (1), `FormatoSaida` (`Jpeg`), `TimeoutSegundos` (300), `DiretorioTemporario` (`Path.GetTempPath()`) |
| `FFmpeg` | `CaminhoExecutavel` (`ffmpeg`) |
| `RabbitMq` | `Enabled` (`false`), `HostName` (`localhost`), `Port` (5672), `VirtualHost` (`frameflow`), `Exchange` (`frameflow.events`), `Queue` (`frameflow.video.processing`), `RoutingKey` (`video.processamento.solicitado`), `PrefetchCount` (1), `RetryIntervalSeconds` (5), `UserName`, `Password` |

`appsettings.Development.json` aponta o S3 para o SeaweedFS local (`ServiceUrl=http://localhost:8333`, `ForcePathStyle=true`).
AccessKey e SecretKey devem ser informadas em conjunto; ausentes, vale a cadeia padrão de credenciais da AWS. As opções são validadas na inicialização.

## Contrato do evento

JSON camelCase; somente `eventVersion` igual a 1 é aceito.

```json
{
  "eventId": "guid",
  "eventVersion": 1,
  "videoUniqueCode": "guid",
  "usuarioUniqueCode": "guid",
  "storageKey": "usuario/video.mp4",
  "nomeOriginal": "sample-5s.mp4",
  "dataOcorrencia": "2025-01-02T03:04:05Z"
}
```

## Execução local

```powershell
dotnet build
dotnet run --project src\FrameFlow.Worker.Host
```

Com `RabbitMq:Enabled=false` o Worker sobe sem conectar ao broker. Com `true`, declara a exchange topic durável e a fila durável com o binding configurado, usa `AutoAck=false` e `BasicQos(PrefetchCount)`, e tenta reconectar a cada `RetryIntervalSeconds`.

## Extração de frames

O FFmpeg é executado via `Process` com `ArgumentList`, sem shell:

```
ffmpeg -nostdin -hide_banner -loglevel error -y -i <video> -map 0:v:0 -vf fps=<fps> -q:v 2 <destino>/frame_%06d.jpg
```

- O vídeo é salvo localmente como `video-original.bin`; o FFmpeg detecta o formato pelo conteúdo.
- `NomeOriginal` e `StorageKey` nunca são usados como caminho local (sem path traversal).
- Retorna somente os `frame_*.jpg` gerados, ordenados pelo nome.
- stdout e stderr são consumidos de forma assíncrona; do stderr guardam-se apenas as últimas linhas.

## Timeout, cancelamento e limpeza

- `Processamento:TimeoutSegundos` limita a extração (`TimeoutException`); `Storage:TimeoutSegundos` limita o download.
- Em timeout ou cancelamento a árvore de processos do FFmpeg é encerrada; `OperationCanceledException` não é mascarada.
- Em falha, o diretório temporário da tentativa e os arquivos parciais são removidos. Em sucesso, o consumer registra o resultado e remove o diretório.

## ACK provisório e NACK sem requeue

- **Sucesso:** ACK. É **provisório** (validação da H10). TODO H11: confirmar somente após persistir o ZIP.
- **JSON inválido, evento inválido, versão incompatível ou falha:** NACK com `requeue=false`, evitando loops infinitos. Sem DLQ (prevista para a H13), essas mensagens podem ser descartadas.
- **Cancelamento do Host:** sem ACK/NACK; a mensagem é reentregue.

## Limitações e evolução

- Sem ZIP nem persistência dos frames (H11).
- Sem DLQ (H13), Outbox/Inbox ou atualização de status do vídeo.
- A declaração da fila usa parâmetros padrão; se a fila do Video API tiver argumentos extras (DLX, TTL), a declaração será recusada pelo broker.
- Formato de saída restrito a JPEG.

## Testes

Suíte padrão (não exige FFmpeg; os testes com FFmpeg real são ignorados):

```powershell
dotnet test
```

Testes com FFmpeg real (trait `Category=FFmpeg`):

```powershell
$env:FRAMEFLOW_FFMPEG_TESTS = "1"
$env:FFMPEG_PATH = "ffmpeg"   # opcional
dotnet test --filter "Category=FFmpeg"
```

Cobertura (Cobertura XML em `TestResults/`):

```powershell
dotnet test --collect:"XPlat Code Coverage" --results-directory TestResults
```

Resultado da H10: 8 testes unitários e 25 de integração aprovados (22 na suíte padrão e 3 com FFmpeg real, que ficam ignorados sem a variável).

| Assembly | Linhas | Branches |
|---|---|---|
| Application | 88,4% (UnitTests) | 70,0% |
| Infrastructure | 62,1% (IntegrationTests) | 65,5% |

O `Host` não possui testes (0%). A cobertura do `Application` pelos testes de integração é parcial (17,4%).

## Evidências do processamento integrado

Fluxo real validado: Video API -> RabbitMQ -> Worker -> SeaweedFS -> FFmpeg, com `FramesPorSegundo=1`.

| Vídeo | Frames | Tempo |
|---|---|---|
| 1 | 6 | 4990 ms |
| 2 | 6 | 809 ms |
| 3 | 6 | 3046 ms |
| **Total** | **18** | |
