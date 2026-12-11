# grpcContract — contrato gRPC do agendador

Projeto que define o contrato entre o cliente e o agendador do Cron Distribuído (TP2) e gera, com o compilador de
protobuf, as classes Java usadas pelos dois lados.

## Lugar na arquitetura

```
                  ┌────────────────────────┐
  clientApp ──────┤  grpcContract  (aqui)  ├────── schedulerApp
  (stubs)         │  Scheduler.proto       │       (implementação do serviço)
                  └────────────────────────┘
                                                    schedulerApp ──► RabbitMQ ──► workerApp
                                                          (cronCommon: mensagens e topologia RabbitMQ)
```

O sistema tem três aplicações: o **cliente** fala com o **agendador** por gRPC (este contrato); o agendador publica jobs
no **RabbitMQ**, os **workers** executam-nos e devolvem o estado pelo RabbitMQ. O contrato gRPC só existe entre
cliente e agendador; a comunicação com os workers é por mensagens (ver `cronCommon`).

Quem usa este projeto: `schedulerApp` (implementa o serviço) e `clientApp` (chama-o). O `workerApp` não depende dele.

## Ficheiros

| Ficheiro | O que faz |
|---|---|
| `src/main/proto/Scheduler.proto` | Contrato do serviço `Scheduler`, igual ao esboço da secção 3.2 do enunciado. Define as 5 operações e as 5 mensagens (ver tabelas abaixo). As opções `java_multiple_files` e `java_package = "cron.grpc"` fazem com que cada mensagem e o serviço sejam gerados como classes separadas no pacote `cron.grpc`. |
| `build.gradle.kts` | Configura o plugin `com.google.protobuf`, que descarrega o `protoc` 3.25.9 e o gerador gRPC 1.84.0 certos para o sistema operativo, e gera o código no build. As dependências gRPC são `api`, por isso quem depende do contrato recebe também o gRPC. Coordenadas: `isel.cron:grpcContract:1.0`. |
| `settings.gradle.kts` | Nome do projeto (`grpcContract`). É este nome, com o `group`, que os outros projetos usam para o encontrar através de `includeBuild`. |

### Operações

| rpc | Tipo de chamada (CD-04.2 p8) | Significado |
|---|---|---|
| `RegisterTask(TaskDef) → TaskId` | unária | Regista uma tarefa periódica; o agendador atribui o id |
| `TriggerNow(TaskId) → ExecId` | unária | Dispara já uma ocorrência extra da tarefa |
| `ListTasks(Empty) → stream TaskDef` | stream de servidor | Lista as tarefas e termina |
| `ListExecutions(TaskId) → stream Execution` | stream de servidor | Histórico de uma tarefa e termina |
| `WatchExecutions(Empty) → stream Execution` | stream de servidor | Fica aberto e envia cada mudança de estado de qualquer execução |

### Mensagens

| Mensagem | Campos |
|---|---|
| `TaskDef` | `id` (vazio no registo), `type` (report, archive, checksum), `interval_seconds`, `input_dir` (relativo a `/data`, ex.: `input/sales`) |
| `Execution` | `exec_id` (`taskId-scheduledTime`), `task_id`, `scheduled_time` (segundos desde a epoch), `state` (DISPATCHED, DONE, FAILED), `result_path`, `error` |
| `TaskId`, `ExecId` | `id` |
| `Empty` | — |

### Classes geradas (em `build/generated/`, não se editam)

| Classe | Usada por |
|---|---|
| `SchedulerGrpc.SchedulerImplBase` | `schedulerApp` estende-a em `SchedulerService` |
| `SchedulerGrpc.SchedulerBlockingStub`, `SchedulerGrpc.SchedulerStub` | `clientApp` (stub bloqueante e não bloqueante) |
| `TaskDef`, `Execution`, `TaskId`, `ExecId`, `Empty` | os dois lados |

## Compilar

Não é preciso compilar à parte: as apps têm `includeBuild("../grpcContract")` e o Gradle compila o contrato
automaticamente. Para o compilar sozinho: `./gradlew build`.
