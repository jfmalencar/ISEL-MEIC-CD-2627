# Cron Distribuído (TP2) — fases 1 a 3

- **Fase 1** (secção 3): contrato gRPC, topologia RabbitMQ e fluxo completo de uma execução
  (disparo → job → worker → resultado → histórico), com **um único agendador**.
- **Fase 2** (secção 4): os workers executam as tarefas num contentor `tp2-tasks:1.0` por job, sobre a pasta de dados
  partilhada, e o estado (DONE/FAILED) sai do código de saída do contentor. O agendador continua a ser único.
- **Fase 3** (secção 5): 3 réplicas do agendador num grupo Spread (`--mode spread`). Qualquer réplica aceita pedidos;
  só o líder (nome mais baixo numa vista com quórum de 2/3) dispara e consome `results`; o estado é replicado por
  difusão com ordem total (SAFE) e uma réplica que entra recebe-o antes de responder a pedidos.

## Projetos

| Pasta | Papel | Classe principal | Documentação |
|---|---|---|---|
| `grpcContract` | `Scheduler.proto` (secção 3.2, sem alterações) e stubs gerados | — | [README](grpcContract/README.md) |
| `cronCommon` | Mensagens dos jobs e resultados (JSON), topologia RabbitMQ, argumentos | — | [README](cronCommon/README.md) |
| `schedulerApp` | Agendador: estado, ciclo de disparo, consumo de `results`, servidor gRPC; na fase 3, réplica num grupo Spread | `cron.scheduler.SchedulerServer` | [README](schedulerApp/README.md) |
| `workerApp` | Worker: consome `jobs.<tipo>` com ack manual e executa cada job num contentor `tp2-tasks` (docker-java) | `cron.worker.Worker` | [README](workerApp/README.md) |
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
- **`input_dir` só da forma `input/...`:** o contentor resolve os caminhos a partir de `/data` e o mesmo caminho absoluto não existe no anfitrião e no contentor (ex.: `C:\...` vs `/data`). O agendador rejeita outros caminhos com `INVALID_ARGUMENT` e o worker volta a verificar.
- **Execução de um job (fase 2):** criar `results/<taskId>/<scheduledTime>/` → `docker rm -f job-<execId>` (contentor deixado por um worker que morreu) → lançar o contentor com docker-java → estado pelo código de saída (0 DONE, outro FAILED com o stderr) → remover o contentor. A diretoria depende só do `execId`, por isso uma reentrega reescreve-a.
- **Fase 3 — máquina de estados replicada:** as operações são difundidas ao grupo `sched` com SAFE e aplicadas por todas as réplicas (incluindo a que enviou) pela ordem de entrega. SAFE e não AGREED porque o líder faz o ack de `results` depois de difundir o estado: com AGREED podia entregar, fazer o ack e falhar antes de os outros receberem (CD-06.2 p18).
- **Fase 3 — liderança:** líder = nome mais baixo na vista, sem troca de mensagens; só com quórum (2 de 3). Ao ganhar a liderança liga o disparo e o consumo de `results`; ao perdê-la desliga-os e cancela o consumidor.
- **Fase 3 — state transfer:** quem entra guarda as operações recebidas; cada membro antigo envia-lhe por unicast o snapshot tirado no momento da vista; instala o primeiro e aplica as operações guardadas. Até lá responde `UNAVAILABLE`.
- **Falha da tarefa vs falha da infraestrutura:** uma tarefa que falha dá FAILED e não é repetida; se o Docker não responder, o job volta à fila sem publicar estado.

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

Imagem das tarefas (uma vez em cada máquina onde corram workers), na pasta `tp02/tasks`:

```bash
docker build -t tp2-tasks:1.0 .
```

RabbitMQ (CD-05.1 p21):

```bash
docker run -d --hostname rabbithost --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:management
```

| Componente | Comando | Argumentos (todos opcionais) |
|---|---|---|
| Agendador | `java -jar schedulerApp/build/libs/schedulerApp-1.0-jar-with-dependencies.jar` | `--name s1` `--port 9000` `--rabbit amqp://guest:guest@localhost:5672` `--reset-queues` `--mode single\|spread` `--spread localhost:4803` `--replicas 3` |
| Worker | `java -jar workerApp/build/libs/workerApp-1.0-jar-with-dependencies.jar` | `--name w1` `--rabbit …` `--types report,archive,checksum` `--data-root /data` `--duration N` `--fail` `--dry-run` |
| Cliente | `java -jar clientApp/build/libs/clientApp-1.0-jar-with-dependencies.jar` | `host porto` (por omissão `localhost 9000`) |

- `--reset-queues` esvazia as filas ao arrancar: são duráveis e guardam jobs de execuções anteriores, mas o estado do agendador só existe em memória.
- `--data-root` é a pasta de dados **no anfitrião** (com `input/` e `results/`), montada em `/data` no contentor. No PC Windows: `--data-root C:\ISEL\1_Semestre\CD\Pratica\repo\tp02\data`; nas VMs: `/data`.
- `--duration N` faz cada tarefa esperar N segundos (tarefa longa); `--fail` faz as tarefas deste worker falharem. Servem para as demonstrações.
- `--dry-run` repõe o comportamento da fase 1 (não lança contentores; `--duration` passa a ser a espera do worker).
- O `input_dir` das tarefas tem de ser `input/...` (ex.: `input/sales` para `report`, `input/documents` para `archive` e `checksum`). Outros caminhos são rejeitados no registo.
- O utilizador `guest` do RabbitMQ só aceita ligações a partir da própria máquina. Para ligar de outra máquina, criar um utilizador e usar `--rabbit amqp://user:pass@IP:5672`.

## Demonstrações da fase 1 (enunciado 3.5)

1. **Duas tarefas de tipos diferentes a sucederem-se**
   - Agendador: `--name s1 --reset-queues`; dois workers: `--name w1` e `--name w2`.
   - Cliente A: opção 5 (WatchExecutions).
   - Cliente B: opção 1 com `report`, 10, `input/sales`; e opção 1 com `archive`, 15, `input/documents`.
   - No cliente A aparecem as execuções a passar de `DISPATCHED` a `DONE`.
2. **TriggerNow:** cliente B, opção 2 com o id de uma tarefa. Aparece uma execução extra com uma hora planeada fora do ciclo; o ciclo normal continua igual.
3. **Repartição pelos workers:** arrancar um terceiro worker (`--name w3`). Cada log mostra jobs diferentes.
4. **Reentrega:** arrancar um worker com `--dry-run --duration 30` (`--name lento`) e parar os outros. Quando ele receber um job, terminá-lo a meio
   (`kill -9` ou Stop no IntelliJ) e arrancar outro worker: recebe o mesmo `execId` com a marca `** REENTREGA **`.

Evidências úteis para o relatório: saída do WatchExecutions, logs dos workers e a consola de gestão do RabbitMQ (http://localhost:15672, separador *Queues*).

Na fase 1 os workers correm com `--dry-run`.

## Demonstrações da fase 2 (enunciado 4.4)

Workers sem `--dry-run` e com `--data-root` a apontar para a pasta de dados.

1. **Execução de tarefas**
   - Registar uma tarefa de cada tipo: `report` com `input/sales`, `archive` e `checksum` com `input/documents`.
   - Mostrar os resultados em `results/<taskId>/<scheduledTime>/` (`report.csv`, `documents.tar.gz`, `SHA256SUMS`, cada um com `summary.json`) e o estado `DONE` no histórico (opção 4) ou no WatchExecutions.
   - Mostrar uma tarefa que falha: um worker com `--fail`, ou uma tarefa `report` com `input/documents` (não tem CSV). O estado fica `FAILED`, com a mensagem de erro do contentor.
2. **Reentrega de jobs**
   - Um worker com `--duration 30` e os outros parados. Quando receber um job, terminá-lo a meio (`kill -9` ou Stop no IntelliJ).
   - Arrancar outro worker: recebe o mesmo `execId` (`** REENTREGA **`), remove o contentor que ficou a correr (`removido contentor anterior job-…`), volta a executar a tarefa na mesma diretoria e o estado fica `DONE`.

Evidências para o relatório: `dir /s data\results` (ou `ls -R /data/results`), o conteúdo de `report.csv`/`SHA256SUMS`, a saída do ListExecutions e os logs dos workers.

## Demonstrações da fase 3 (enunciado 5.6)

Um daemon Spread a correr (lab07: WSL2 ou VM). As 3 réplicas na mesma máquina, com nomes e portos diferentes:

```bash
java -jar schedulerApp/build/libs/schedulerApp-1.0-jar-with-dependencies.jar --mode spread --name s1 --port 9001 --reset-queues
java -jar schedulerApp/build/libs/schedulerApp-1.0-jar-with-dependencies.jar --mode spread --name s2 --port 9002
java -jar schedulerApp/build/libs/schedulerApp-1.0-jar-with-dependencies.jar --mode spread --name s3 --port 9003
```

(acrescentar `--spread IP:4803` se o daemon não estiver em `localhost`). O log de cada réplica mostra as vistas, o
estado recebido e quem é líder (`[grupo s1] PASSOU A LÍDER`). Arrancar também um ou mais workers e dois clientes,
ligados a réplicas diferentes (ex.: `clientApp ... localhost 9002` com WatchExecutions e `localhost 9003` para registar).

1. **Falha do líder antes de um disparo**
   - Registar uma tarefa com um intervalo de 30 s (em qualquer réplica).
   - Terminar o líder (`s1`) uns segundos antes de uma ocorrência (Ctrl+C, Stop no IntelliJ ou `kill -9`).
   - `s2` passa a líder e dispara a ocorrência com atraso: no log, `atraso=Ns` com o `scheduledTime` original; no WatchExecutions a execução chega a `DONE`.
2. **Entrada de um novo elemento no grupo**
   - Com tarefas registadas e execuções no histórico, voltar a arrancar `s1` (ou uma réplica nova, ex.: `s4` com `--port 9004`).
   - O log mostra `estado recebido de ... (N tarefas, M execuções ...)`; um cliente ligado a essa réplica vê as tarefas com ListTasks (opção 3) e o histórico com ListExecutions (opção 4).
   - Se `s1` voltar, passa a ser o líder de novo (nome mais baixo).
3. **Quórum (extra)**: com só uma réplica viva, nenhuma dispara (`líder nenhum` na vista); ao voltar uma segunda, o disparo é retomado e as ocorrências em atraso saem com o `scheduledTime` original.
4. **TriggerNow numa réplica que não é líder (extra)**: a execução extra é criada pelo líder e aparece em todas as réplicas.

Evidências para o relatório: logs das réplicas (vistas, `PASSOU A LÍDER`, `estado recebido`), saída do WatchExecutions e do ListExecutions na réplica nova.

## O que fica para as fases seguintes

- Fase 4: configuração, mais duas alterações de código já feitas: o agendador aceita `--data-root /data` para rejeitar no registo um `input_dir` que não existe, e o worker para o seu contentor quando termina (o job volta à fila). Em cada uma das 3 VMs: volume Gluster montado em `/data`, um daemon Spread (configuração do `spread-gcp-3vm.md` do lab07), uma réplica do agendador (`--mode spread --spread localhost:4803 --data-root /data`) e workers com `--data-root /data`. O RabbitMQ corre numa das VMs e as réplicas e os workers das outras ligam-se a ele com um utilizador próprio (`--rabbit amqp://user:pass@IP:5672`).
