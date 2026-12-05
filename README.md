# frameflow-video-worker
Worker .NET 10 do FrameFlow: consome pedidos de processamento de vídeo do RabbitMQ, baixa o vídeo original do storage S3 (SeaweedFS), extrai frames JPEG com FFmpeg, compacta em ZIP e envia para o bucket videos-processed.

> Status: H11 completa (consumo, download, extração, compactação e upload). DLQ e eventos de conclusão ficam para a H13.

## Objetivo e responsabilidades

- Consumir o evento `ProcessamentoVideoSolicitado` publicado pelo Video API.
- Baixar o vídeo original do storage S3 compatível (SeaweedFS ou AWS S3) para um arquivo temporário, em streaming.
- Extrair frames JPEG com FFmpeg na frequência configurada.
- Compactar os frames em arquivo ZIP usando `System.IO.Compression.ZipFile`.
- Enviar o ZIP para o bucket `videos-processed` com StorageKey determinística: `{usuarioUniqueCode:D}/{videoUniqueCode:D}.zip`.
- Confirmar ACK no RabbitMQ somente após o upload do ZIP ser concluído com sucesso.
- Registrar o resultado (`ResultadoProcessamentoVideo` com `StorageKeyZip`, `TotalFrames`, `TamanhoZipBytes`).
- Limpar automaticamente os arquivos temporários em todos os cenários (sucesso, falha, cancelamento).
- **Não** acessa o banco do Video API (PostgreSQL).

## Arquitetura e estrutura

Arquitetura hexagonal, com services como casos de uso (sem CQRS, MediatR ou AutoMapper).

| Projeto | Responsabilidade |
|---|---|
| `src/FrameFlow.Worker.Domain` | Reservado ao domínio (sem entidades nesta etapa). |
| `src/FrameFlow.Worker.Application` | Contrato `ProcessamentoVideoSolicitado`, contrato `ResultadoProcessamentoVideo` (StorageKeyZip, TotalFrames, TamanhoZipBytes), interfaces (`IStorageService`, `IExtratorFramesService`, `ICompactadorFramesService`, `IProcessamentoVideoService`), `ProcessamentoVideoService` e `ProcessamentoVideoOptions`. |
| `src/FrameFlow.Worker.Infrastructure` | `S3StorageService`/`S3ClientFactory` (AWSSDK.S3 com upload em streaming), `FFmpegExtratorFramesService` (Process), `ZipCompactadorFramesService` (System.IO.Compression), `RabbitMqVideoConsumer` (RabbitMQ.Client 7) e o registro de DI. |
| `src/FrameFlow.Worker.Host` | Worker Service, configuração e ponto de entrada. |
| `tests/FrameFlow.Worker.UnitTests` | Testes do caso de uso (xUnit + Moq). |
| `tests/FrameFlow.Worker.IntegrationTests` | Testes de S3, FFmpeg, RabbitMQ, ZIP e DI. |

Fluxo: `Video API → RabbitMQ → Worker → SeaweedFS → FFmpeg → System.IO.Compression → S3 (videos-processed)`.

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
| `Storage` | `BucketOriginal` (`videos-original`), `BucketProcessado` (`videos-processed`), `Region` (`us-east-1`), `ServiceUrl`, `ForcePathStyle`, `AccessKey`, `SecretKey`, `TimeoutSegundos` (60), `MaxTentativas` (2) |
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

## Compactação e armazenamento do ZIP

1. **Extração:** FFmpeg gera `frame_000001.jpg`, `frame_000002.jpg`, etc. no diretório isolado `frameflow-{Guid:N}`.

2. **Compactação:** `ZipCompactadorFramesService` compacta todos os frames em `resultado.zip` usando `System.IO.Compression.ZipFile.CreateFromDirectory`, validando que o ZIP não está vazio.

3. **StorageKey determinística:** Construida como `{usuarioUniqueCode:D}/{videoUniqueCode:D}.zip`.
   - Exemplo: `550e8400-e29b-41d4-a716-446655440000/550e8400-e29b-41d4-a716-446655440001.zip`

4. **Upload:** `S3StorageService.EnviarZipAsync` envia o ZIP para o bucket `videos-processed` em streaming, com validação de integridade via tamanho.

5. **Resultado:** `ResultadoProcessamentoVideo` contém:
   - `StorageKeyZip`: chave no S3
   - `TotalFrames`: número de arquivos JPEG extraídos
   - `TamanhoZipBytes`: tamanho do arquivo ZIP compactado

## ACK confirmado após armazenamento

- **Antes da H11:** ACK era provisório (após validação, antes do armazenamento).
- **H11:** ACK ocorre **somente após `EnviarZipAsync` completar com sucesso**, garantindo que o resultado está persistido e recuperável.
- **NACK sem requeue:** Falhas de JSON inválido, evento inválido, versão incompatível ou processamento (download, extração, compactação, upload) retornam NACK com `requeue=false`, evitando loops infinitos. DLQ é prevista para a H13.
- **Reentrega:** Cancelamento do Host durante o processamento **não emite ACK nem NACK**; a mensagem é reentregue automaticamente pelo broker.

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

- `Processamento:TimeoutSegundos` limita a extração (`TimeoutException`); `Storage:TimeoutSegundos` limita download e upload.
- Em timeout ou cancelamento a árvore de processos do FFmpeg é encerrada; `OperationCanceledException` não é mascarada.
- **Limpeza:** Em falha, o diretório temporário da tentativa e os arquivos parciais são removidos. Em sucesso, o consumer registra o resultado e remove o diretório. A falha de limpeza no `finally` é registrada em log, mas **não mascara exceções do fluxo principal**.
- **Sem reentrada indefinida:** NACK com `requeue=false` evita loops; reentrega ocorre apenas em cancelamento do Host.

## ACK provisório e NACK sem requeue

- **Sucesso:** ACK. É **provisório** (validação da H10). TODO H11: confirmar somente após persistir o ZIP.
- **JSON inválido, evento inválido, versão incompatível ou falha:** NACK com `requeue=false`, evitando loops infinitos. Sem DLQ (prevista para a H13), essas mensagens podem ser descartadas.
- **Cancelamento do Host:** sem ACK/NACK; a mensagem é reentregue.

## Limitações e evolução

- Sem DLQ (H13), Outbox/Inbox ou atualização de status do vídeo.
- Sem eventos de conclusão publicados para o Video API.
- A declaração da fila usa parâmetros padrão; se a fila do Video API tiver argumentos extras (DLX, TTL), a declaração será recusada pelo broker.
- Formato de saída restrito a JPEG.
- **Resiliência limitada:** Sem retry automático de falhas transitórias (HTTP 5xx, timeouts transientes). Falhas impeddem ACK; reentrega acontece apenas em cancelamento do Host.
- **Idempotência:** Sem mecanismo de detecção de duplicatas (`eventId`, RequestId). Se um evento for reprocessado, o ZIP será sobrescrito no bucket.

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

Resultado da H11: Teste integrado com RabbitMQ real, SeaweedFS e FFmpeg validado. 
- **VideoUniqueCode:** `eb2be3b2-146a-465d-bbd8-cbf7137d01f9`
- **StorageKeyZip:** `{usuarioUniqueCode:D}/{videoUniqueCode:D}.zip`
- **Tamanho do ZIP:** 3.655.831 bytes
- **Fluxo:** Consumo RabbitMQ → Download → Extração FFmpeg (6 frames) → Compactação ZIP → Upload S3 (videos-processed) → ACK → Limpeza

Todas as etapas validadas com sucesso em ambiente local com SeaweedFS e RabbitMQ.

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
