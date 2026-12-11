# Cron Distribuído (TP2) — fase 1

Fase 1 do enunciado (secção 3): contrato gRPC, topologia RabbitMQ e fluxo completo de uma execução
(disparo → job → worker → resultado → histórico), com **um único agendador** e workers que **só registam** o que executariam.

## Projetos

| Pasta | Papel | Classe principal | Documentação |
|---|---|---|---|
| `grpcContract` | `Scheduler.proto` (secção 3.2, sem alterações) e stubs gerados | — | [README](grpcContract/README.md) |
| `cronCommon` | Mensagens dos jobs e resultados (JSON), topologia RabbitMQ, argumentos | — | [README](cronCommon/README.md) |
| `schedulerApp` | Agendador: estado, ciclo de disparo, consumo de `results`, servidor gRPC | `cron.scheduler.SchedulerServer` | [README](schedulerApp/README.md) |
| `workerApp` | Worker: consome `jobs.<tipo>` com ack manual (fase 1: dry-run) | `cron.worker.Worker` | [README](workerApp/README.md) |
| `clientApp` | Cliente de consola (menu) | `cron.client.Client` | [README](clientApp/README.md) |

Cada projeto tem um README com o seu lugar na arquitetura e o que faz cada ficheiro fonte.

O `grpcContract` e o `cronCommon` são builds incluídos (`includeBuild`): as pastas têm de estar lado a lado.

## Topologia RabbitMQ

```
Scheduler --routing key = tipo--> exchange jobs (direct) --> jobs.report | jobs.archive | jobs.checksum --> Workers
Workers --> exchange results (fanout) --> fila results --> Scheduler
```

Exchanges e filas duráveis, mensagens persistentes, ack manual nos workers e no agendador. Os jobs são publicados
com *publisher confirms*. Todos os componentes declaram a topologia ao arrancar (é idempotente), por isso a ordem de arranque não importa.

## Decisões de desenho (para o relatório)

- **Estado do agendador só muda por operações** (`REGISTER`, `DISPATCHED`, `DONE`/`FAILED`) aplicadas por ordem numa única thread de estado.
  Os pedidos gRPC, os ticks e os resultados entregam o trabalho a essa thread. Na fase 3 as mesmas operações passam a ser difundidas no grupo Spread (`StateLog`).
- **Ordem no disparo:** publicar o job → esperar a confirmação do broker → aplicar `DISPATCHED` (e só então o `k` avança).
- **Ordem no worker:** executar → publicar o estado (com confirmação) → ack do job. Um worker que morre antes do ack provoca a reentrega do job.
- **Atualizações idempotentes:** um resultado repetido ou de uma execução desconhecida é ignorado (o RabbitMQ entrega *at-least-once*).
- **`basicQos(1, true)` no worker:** no máximo um job sem ack por worker, mesmo a consumir as três filas, para os jobs irem para os workers livres.
- **Ids das tarefas:** `nomeDaRéplica-contador` (ex.: `s1-3`), únicos sem coordenação (prepara a fase 3).

## Compilar

Em cada um dos projetos `schedulerApp`, `workerApp` e `clientApp` (o contrato e o cronCommon compilam-se automaticamente):

```bash
./gradlew shadowJar        # Windows: gradlew.bat shadowJar ; se der "permission denied": sh gradlew shadowJar
```

Jars gerados: `build/libs/<projeto>-1.0-jar-with-dependencies.jar`.

Verificação do estado do agendador, sem bibliotecas (a partir de `schedulerApp/`):

```bash
javac -d /tmp/check src/main/java/cron/scheduler/SchedulerState.java src/test/java/cron/scheduler/SchedulerStateCheck.java
java -cp /tmp/check cron.scheduler.SchedulerStateCheck
```

## Executar

RabbitMQ (CD-05.1 p21):

```bash
docker run -d --hostname rabbithost --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:management
```

| Componente | Comando | Argumentos (todos opcionais) |
|---|---|---|
| Agendador | `java -jar schedulerApp/build/libs/schedulerApp-1.0-jar-with-dependencies.jar` | `--name s1` `--port 9000` `--rabbit amqp://guest:guest@localhost:5672` `--reset-queues` |
| Worker | `java -jar workerApp/build/libs/workerApp-1.0-jar-with-dependencies.jar` | `--name w1` `--rabbit …` `--types report,archive,checksum` `--sleep N` |
| Cliente | `java -jar clientApp/build/libs/clientApp-1.0-jar-with-dependencies.jar` | `host porto` (por omissão `localhost 9000`) |

- `--reset-queues` esvazia as filas ao arrancar: são duráveis e guardam jobs de execuções anteriores, mas o estado do agendador só existe em memória.
- `--sleep N` faz o worker esperar N segundos por job (simula um job longo).
- O utilizador `guest` do RabbitMQ só aceita ligações a partir da própria máquina. Para ligar de outra máquina, criar um utilizador e usar `--rabbit amqp://user:pass@IP:5672`.

## Demonstrações da fase 1 (enunciado 3.5)

1. **Duas tarefas de tipos diferentes a sucederem-se**
   - Agendador: `--name s1 --reset-queues`; dois workers: `--name w1` e `--name w2`.
   - Cliente A: opção 5 (WatchExecutions).
   - Cliente B: opção 1 com `report`, 10, `input/sales`; e opção 1 com `archive`, 15, `input/documents`.
   - No cliente A aparecem as execuções a passar de `DISPATCHED` a `DONE`.
2. **TriggerNow:** cliente B, opção 2 com o id de uma tarefa. Aparece uma execução extra com uma hora planeada fora do ciclo; o ciclo normal continua igual.
3. **Repartição pelos workers:** arrancar um terceiro worker (`--name w3`). Cada log mostra jobs diferentes.
4. **Reentrega:** arrancar um worker com `--sleep 30` (`--name lento`) e parar os outros. Quando ele receber um job, terminá-lo a meio
   (`kill -9` ou Stop no IntelliJ) e arrancar outro worker: recebe o mesmo `execId` com a marca `** REENTREGA **`.

Evidências úteis para o relatório: saída do WatchExecutions, logs dos workers e a consola de gestão do RabbitMQ (http://localhost:15672, separador *Queues*).

## O que fica para as fases seguintes

- Fase 2: o worker passa a executar o contentor `tp2-tasks:1.0` (outro `JobExecutor`) e a criar `results/<taskId>/<scheduledTime>/`.
- Fase 3: `SpreadLog` em vez de `LocalLog`, líder (o `Ticker.setEnabled` e o `ResultConsumer.start/stop` já existem), `TRIGGER` difundido e *state transfer*.
- Fase 4: só configuração (`/data` passa a ser o volume Gluster).
