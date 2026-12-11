# workerApp — worker

O worker recebe jobs das filas `jobs.<tipo>`, executa-os e publica o estado da execução no exchange `results`.
Não tem estado: podem correr quantos workers se quiser, e o RabbitMQ reparte os jobs entre eles.
Fase 1: o worker não executa nada, só escreve o comando que executaria.

## Lugar na arquitetura

```
  clientApp ──gRPC──► schedulerApp ──► exchange jobs (direct) ──► jobs.report / jobs.archive / jobs.checksum
                            ▲                                                   │
                            │                                                   ▼
                       fila results ◄── exchange results (fanout) ◄──── ┌──────────────────────┐
                                                                        │  workerApp  (aqui)   │  ×N
                                                                        └──────────────────────┘
```

Depende só de `cronCommon` (mensagens e topologia). Não usa gRPC.

## Arquitetura interna

```
 RabbitMQ jobs.<tipo> ──► JobConsumer ──► JobExecutor.execute(job) ──► ResultMessage
                              │                (fase 1: DryRunExecutor)       │
                              │                                               ▼
                              └── ack do job ◄── confirmação ◄── publicar no exchange results
```

Regras (enunciado 3.3 e 4.2):
- **Ack manual:** o job só sai da fila depois de tratado. Se o worker morrer antes do ack, o RabbitMQ entrega-o a outro worker.
- **Publicar o estado e só depois fazer o ack.** Se o worker morrer entre os dois, o estado chega repetido e o agendador ignora-o.
- **`basicQos(1, true)`:** no máximo um job sem ack em todo o canal, mesmo a consumir as três filas. Assim um worker ocupado não retém jobs que outros workers livres podiam executar.

## Ficheiros

| Ficheiro | O que faz |
|---|---|
| `Worker.java` | Ponto de entrada (`main`). Lê os argumentos (`--name`, `--rabbit`, `--types`, `--sleep`), valida os tipos, liga ao RabbitMQ, declara a topologia e arranca o `JobConsumer` com o executor da fase 1. O shutdown hook fecha a ligação: o job em curso, sem ack, volta à fila. |
| `JobConsumer.java` | Consome as filas dos tipos pedidos com ack manual e `basicQos(1, true)`. Por job: lê o JSON (descarta mensagens inválidas), escreve no log se é uma reentrega (`** REENTREGA **`), chama o executor, publica o estado no exchange `results` com confirmação do broker e só depois faz o ack. Se a publicação falhar, repõe o job na fila. Usa dois canais: um para consumir e fazer os acks, outro para publicar os estados. |
| `JobExecutor.java` | Interface "executar um job e devolver o estado a publicar". Separa o protocolo de mensagens (no `JobConsumer`) da forma de executar, que muda na fase 2. |
| `DryRunExecutor.java` | Executor da fase 1 (enunciado 3.1): escreve o comando `docker run … tp2-tasks:1.0 <tipo> --input … --output results/<taskId>/<scheduledTime>` que executaria, espera `--sleep` segundos (simula um job longo para a demonstração da reentrega) e devolve DONE com `result_path` vazio, como no exemplo da secção 3.4. |
| `build.gradle.kts` | Aplicação com o plugin shadow. Depende de `isel.cron:cronCommon:1.0`. |
| `settings.gradle.kts` | `includeBuild` do `cronCommon`. |

## Compilar e executar

```bash
./gradlew shadowJar
java -jar build/libs/workerApp-1.0-jar-with-dependencies.jar [--name w1] \
     [--rabbit amqp://guest:guest@localhost:5672] [--types report,archive,checksum] [--sleep N]
```

## Fases seguintes

- Fase 2: um novo `JobExecutor` que cria `results/<taskId>/<scheduledTime>/`, remove um contentor `job-<execId>` que tenha ficado de um worker anterior, lança o contentor `tp2-tasks:1.0` e devolve DONE (código de saída 0, com o `result_path`) ou FAILED (outro código, com o stderr). O `JobConsumer` não muda.
