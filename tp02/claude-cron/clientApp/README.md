# clientApp — cliente de consola

Cliente com menu que usa as 5 operações gRPC do agendador: registar tarefas, disparar uma ocorrência, listar tarefas
e execuções e acompanhar as execuções em tempo real.

## Lugar na arquitetura

```
  ┌──────────────────────┐
  │  clientApp  (aqui)   │──gRPC (grpcContract)──► schedulerApp ──► RabbitMQ ──► workerApp
  └──────────────────────┘
```

Depende só de `grpcContract`. Não fala com o RabbitMQ nem com os workers: tudo passa pelo agendador.
Na fase 3 pode ligar-se a qualquer réplica do agendador, indicando o respetivo host e porto.

## Ficheiros

| Ficheiro | O que faz |
|---|---|
| `src/main/java/cron/client/Client.java` | Ponto de entrada e menu. Cria o canal gRPC e dois stubs: o bloqueante para as opções 1 a 4 e o não bloqueante para a 5. As opções: **1 RegisterTask** (pede tipo, intervalo e `input_dir`; mostra o id atribuído), **2 TriggerNow** (mostra o `execId` criado), **3 ListTasks**, **4 ListExecutions** (iteram o stream devolvido pelo stub bloqueante), **5 WatchExecutions** (subscrição com um `ClientResponseObserver`: imprime cada mudança de estado até se carregar Enter e depois cancela a chamada). Os erros do agendador (`Status`) são mostrados com o código e a descrição. |
| `build.gradle.kts` | Aplicação com o plugin shadow. Depende de `isel.cron:grpcContract:1.0`. A tarefa `run` liga o teclado, para o menu funcionar com `gradle run`. |
| `settings.gradle.kts` | `includeBuild` do `grpcContract`. |

## Tipos de chamada usados (CD-04.2)

| Opção | rpc | Stub | Caso gRPC |
|---|---|---|---|
| 1 | `RegisterTask` | bloqueante | unária |
| 2 | `TriggerNow` | bloqueante | unária |
| 3 | `ListTasks` | bloqueante (devolve `Iterator`) | stream de servidor |
| 4 | `ListExecutions` | bloqueante (devolve `Iterator`) | stream de servidor |
| 5 | `WatchExecutions` | não bloqueante (`StreamObserver`) | stream de servidor, aberto |

## Compilar e executar

```bash
./gradlew shadowJar
java -jar build/libs/clientApp-1.0-jar-with-dependencies.jar [host] [porto]     # por omissão: localhost 9000
```

O `input_dir` tem de ser relativo a `/data` e estar dentro de `input/`: `input/sales` para `report`, `input/documents` para `archive` e `checksum`. O agendador rejeita outros caminhos (por exemplo `C:\...`) com `INVALID_ARGUMENT`.
