# schedulerApp — agendador

O agendador guarda as tarefas periódicas, dispara cada ocorrência à hora certa (publica um job no RabbitMQ), recebe
dos workers o estado de cada execução e responde aos pedidos do cliente por gRPC.
Fase 1: uma só instância, estado só em memória.

## Lugar na arquitetura

```
  clientApp ──gRPC (grpcContract)──► ┌──────────────────────────┐
                                     │  schedulerApp  (aqui)    │──publica jobs──► exchange jobs ──► jobs.<tipo> ──► workerApp
                                     │                          │                                                       │
                                     │                          │◄──consome────── fila results ◄── exchange results ◄───┘
                                     └──────────────────────────┘
```

Depende de `grpcContract` (serviço gRPC) e de `cronCommon` (mensagens e topologia RabbitMQ).

## Arquitetura interna

O agendador recebe trabalho de três lados, e tudo o que lê ou altera o estado corre numa **única thread**, a `state`:

```
 Cliente ──gRPC──► SchedulerService ─┐
                                     │  entregam o trabalho
 Relógio (1 s) ──► Ticker ───────────┼──────────────► thread "state" ──► SchedulerState
                                     │                     │
 RabbitMQ results ► ResultConsumer ──┘                     ├──► JobPublisher ──► exchange jobs
                                                           └──► ExecutionWatchers ──► clientes em WatchExecutions
```

Como só essa thread toca no estado, não há corridas entre um registo, um tick e um resultado, e o estado não precisa
de `synchronized`. As threads do gRPC e a do consumidor RabbitMQ só entregam o trabalho e esperam pela resposta.

O estado só muda através de três operações (`Register`, `Dispatched`, `Finished`), que passam pelo `StateLog`.
Na fase 1 são aplicadas logo (`LocalLog`); na fase 3 passam a ser difundidas no grupo Spread antes de serem
aplicadas, sem alterar o resto do código.

## Ficheiros

| Ficheiro | O que faz |
|---|---|
| `SchedulerServer.java` | Ponto de entrada (`main`). Lê os argumentos, liga ao RabbitMQ e declara a topologia (esvazia as filas com `--reset-queues`), cria o estado e a thread de estado, agenda um tick por segundo, arranca o consumidor de resultados e o servidor gRPC. O shutdown hook fecha os streams abertos, o servidor e a ligação ao RabbitMQ. |
| `SchedulerState.java` | O estado do agendador: tarefas (definição, `t0`, `k` da próxima ocorrência) e execuções (`execId`, estado, `result_path`, erro). Muda só por operações: `Register` regista a tarefa; `Dispatched` cria a execução e, se for a ocorrência periódica k, avança o `k`; `Finished` passa a execução a DONE ou FAILED. Todas são idempotentes (aplicar duas vezes não muda nada), o que torna inofensivos os resultados repetidos do RabbitMQ. `overdue(agora)` devolve as ocorrências em atraso (`t0 + k·intervalo ≤ agora`). Avisa o `ExecutionWatchers` de cada mudança. Não tem dependências externas, para poder ser testado sozinho. |
| `StateLog.java` | Interface do caminho por onde passam as operações: `submit(op)` devolve um future que conclui quando a operação foi aplicada. Na fase 3 é isto que permite fazer o ack de `results` só depois de o estado ter sido difundido. |
| `LocalLog.java` | Implementação da fase 1: aplica a operação de imediato. |
| `Ticker.java` | Ciclo de disparo (enunciado 2.2, a partir do `SchedulerMock`). A cada segundo, para cada ocorrência em atraso: publica o job, espera a confirmação do broker e só depois submete `Dispatched`. Se a publicação falhar, as ocorrências seguintes dessa tarefa esperam pelo próximo tick, por ordem. `triggerNow` faz o mesmo com hora planeada = agora e sem mexer no `k`. O conjunto `inFlight` impede publicar duas vezes a mesma ocorrência enquanto o `Dispatched` não é aplicado (relevante na fase 3); `setEnabled` liga e desliga o disparo (fase 3: só o líder dispara). |
| `JobPublisher.java` | Publica o job no exchange `jobs` com routing key = tipo, em mensagem persistente, e espera a confirmação do broker (publisher confirms). Usa `waitForConfirms` e não `waitForConfirmsOrDie`, que fecharia o canal à primeira falha. |
| `ResultConsumer.java` | Consome a fila `results` com ack manual. Por cada mensagem: converte-a numa operação `Finished`, entrega-a à thread de estado, espera que seja aplicada e só depois faz o ack. Mensagens malformadas são descartadas (nack sem reposição); falhas a aplicar repõem a mensagem na fila. `start`/`stop` ligam e desligam o consumo (fase 3: só o líder consome). |
| `SchedulerService.java` | Implementação das 5 operações gRPC. Valida o `RegisterTask` (tipo válido, intervalo > 0, `input_dir` só da forma `input/...`, ver `InputDirs` no cronCommon), gera o id `nomeDaRéplica-contador` (ex.: `s1-3`) e fixa o `t0`. Entrega todo o acesso ao estado à thread de estado. Os erros seguem `Status` (CD-04.2 p19): `INVALID_ARGUMENT`, `NOT_FOUND` para tarefas inexistentes, `UNAVAILABLE` se o RabbitMQ falhar. |
| `ExecutionWatchers.java` | Clientes ligados ao `WatchExecutions`. Recebe do estado cada mudança de execução e envia-a a todos (sempre a partir da thread de estado, porque um `StreamObserver` não pode ser usado por várias threads ao mesmo tempo). Remove os clientes que cancelam. |
| `Protos.java` | Converte o estado interno nas mensagens do contrato (`TaskDef`, `Execution`). |
| `src/test/java/.../SchedulerStateCheck.java` | Verificação do `SchedulerState` sem bibliotecas (34 verificações): exemplo da secção 2.2 do enunciado, tick atrasado, `TriggerNow` sem mexer no `k`, operações repetidas, resultados de execuções desconhecidas, duas réplicas com as mesmas operações a ficarem iguais. |
| `build.gradle.kts` | Aplicação com o plugin shadow (jar com todas as dependências). Depende de `isel.cron:grpcContract:1.0` e `isel.cron:cronCommon:1.0`. |
| `settings.gradle.kts` | `includeBuild` do `grpcContract` e do `cronCommon` (pastas lado a lado). |

## Fluxos principais

| Situação | Sequência |
|---|---|
| RegisterTask | validar (o `input_dir` tem de ser `input/...`; caminhos do Windows ou absolutos dão `INVALID_ARGUMENT`) → id `s1-N`, `t0` = agora → `Register` na thread de estado → devolve o id |
| Tick | `overdue(agora)` → por ocorrência: publicar job → confirmação → `Dispatched` (o `k` avança) → `WatchExecutions` recebe DISPATCHED |
| TriggerNow | igual ao tick, com hora planeada = agora e `periodic = false` |
| Resultado | ler JSON → `Finished` aplicado na thread de estado → ack → `WatchExecutions` recebe DONE/FAILED |

Ordens que importam (enunciado 5.3, já cumpridas na fase 1): **publicar o job antes de aplicar `Dispatched`**
(se falhar entre os dois, a ocorrência é repetida com o mesmo `execId`; ao contrário perdia-se) e **aplicar o estado
antes do ack de `results`** (se falhar antes do ack, a mensagem volta à fila).

## Compilar e executar

```bash
./gradlew shadowJar
java -jar build/libs/schedulerApp-1.0-jar-with-dependencies.jar [--name s1] [--port 9000] \
     [--rabbit amqp://guest:guest@localhost:5672] [--reset-queues]
```

Teste do estado, sem bibliotecas:

```bash
javac -d /tmp/check src/main/java/cron/scheduler/SchedulerState.java src/test/java/cron/scheduler/SchedulerStateCheck.java
java -cp /tmp/check cron.scheduler.SchedulerStateCheck
```

## Fases seguintes

- Fase 3: `SpreadLog` em vez do `LocalLog`; eleição do líder (`Ticker.setEnabled`, `ResultConsumer.start/stop`); `TRIGGER` difundido ao grupo; *state transfer* do `SchedulerState` para réplicas que entram.
