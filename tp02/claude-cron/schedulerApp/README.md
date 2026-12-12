# schedulerApp — agendador

O agendador guarda as tarefas periódicas, dispara cada ocorrência à hora certa (publica um job no RabbitMQ), recebe
dos workers o estado de cada execução e responde aos pedidos do cliente por gRPC.

Dois modos:
- **`--mode single`** (fases 1 e 2, por omissão): uma só instância, sempre líder.
- **`--mode spread`** (fase 3): 3 réplicas num grupo Spread `sched`. Qualquer réplica aceita pedidos; só o líder
  dispara e consome `results`; se o líder falhar, outra réplica assume sem perder ocorrências.

## Lugar na arquitetura

```
  clientApp ──gRPC──► ┌──────────────────────────────┐
  (qualquer réplica)  │ schedulerApp ×3  (aqui)      │──publica jobs──► exchange jobs ──► jobs.<tipo> ──► workerApp
                      │ grupo Spread "sched"          │                                                      │
                      │ líder: dispara e consome      │◄──consome────── fila results ◄── exchange results ◄──┘
                      └──────────────────────────────┘
```

Depende de `grpcContract` (serviço gRPC), de `cronCommon` (mensagens e topologia RabbitMQ) e, na fase 3, da biblioteca
Java do Spread 5.0.1 (`libs/spread-5.0.1.jar`, a mesma do lab07).

## Arquitetura interna

Tudo o que lê ou altera o estado corre numa **única thread**, a `state`. Os pedidos gRPC, os ticks, os resultados do
RabbitMQ e (na fase 3) as mensagens e vistas do Spread entregam o trabalho a essa thread, que o executa por ordem.

```
 Cliente ──gRPC──► SchedulerService ─┐
 Relógio (1 s) ──► Ticker (líder) ───┤
 RabbitMQ results ► ResultConsumer ──┤──► thread "state" ──► SchedulerState ──► ExecutionWatchers ──► WatchExecutions
 (líder)                             │          ▲
                                     │          │  ops, vistas e STATE, pela ordem de entrega
 Spread "sched" ──► SpreadReplica ───┘──► ReplicaCore (liderança, quórum, state transfer)
```

O estado só muda através de operações (`Register`, `Dispatched`, `Finished`) que passam pelo `StateLog`:

| Modo | StateLog | O que acontece a uma operação |
|---|---|---|
| single | `LocalLog` | é aplicada logo |
| spread | `SpreadLog` | é difundida ao grupo com ordem total (SAFE) e aplicada por **todas** as réplicas, incluindo a que a enviou, quando é entregue. O future de `submit` só conclui nessa altura |

Como todas as réplicas aplicam as mesmas operações pela mesma ordem, ficam com o mesmo estado (máquina de estados
replicada, enunciado 5.4).

### Fase 3: liderança, quórum e state transfer

- **Líder** = réplica com o nome mais baixo na vista (enunciado 5.2). Todas recebem as mesmas vistas pela mesma ordem e chegam à mesma conclusão sem trocar mensagens.
- **Quórum:** só há líder se a vista tiver a maioria das réplicas configuradas (2 de 3). Sem maioria ninguém dispara nem consome `results`.
- **Mudança de papel** (`Leadership`): ao passar a líder liga o `Ticker` e o consumidor de `results`; o primeiro tick dispara as ocorrências em atraso com o `scheduledTime` original. Ao deixar de ser líder desliga o `Ticker` e cancela o consumidor (`basicCancel`).
- **State transfer:** a réplica que entra fica à espera e guarda as operações que lhe são entregues. Cada membro antigo com estado envia-lhe, por unicast, o snapshot tirado no momento em que processa a vista de entrada. A réplica nova instala o primeiro que chega, aplica as operações guardadas e só então responde a pedidos (até lá, `UNAVAILABLE`). Pela sincronia virtual, as mensagens entregues depois da vista são as mesmas para todos os membros, por isso snapshot + operações guardadas = estado das outras. O primeiro membro do grupo começa com o estado vazio.
- **SAFE e não AGREED** (CD-06.2 p18): com AGREED, o líder podia entregar um `FINISHED`, fazer o ack de `results` e falhar antes de os outros o receberem; o estado perdia-se e a mensagem já tinha saído da fila. Com SAFE só há entrega quando todos os daemons têm a mensagem. O lab07 também usa SAFE.

### Ordens que importam (enunciado 5.3)

| Passo | Ordem | Se falhar entre os dois passos |
|---|---|---|
| Disparo (líder) | publicar o job (com confirmação do broker) → difundir `DISPATCHED` | o novo líder dispara a mesma ocorrência com o mesmo `execId` (execução repetida, aceitável); na ordem inversa a ocorrência perdia-se |
| Resultado (líder) | difundir `FINISHED` → ack de `results` | a mensagem, sem ack, volta à fila e o novo líder consome-a; com o ack primeiro, a execução ficava em `DISPATCHED` para sempre |
| TriggerNow (qualquer réplica) | fixar `scheduledTime` = agora → difundir `TRIGGER` → responder ao cliente; o líder, ao entregar o `TRIGGER`, publica o job e difunde `DISPATCHED` sem mexer no `k` | o `TriggerNow` perde-se (aceite no enunciado, 5.1) |

## Ficheiros

| Ficheiro | O que faz |
|---|---|
| `SchedulerServer.java` | Ponto de entrada (`main`). Lê os argumentos, liga ao RabbitMQ e declara a topologia, cria o estado e a thread de estado e monta os componentes do modo escolhido: no `single`, `LocalLog` e consumidor de `results` sempre ligado; no `spread`, `SpreadReplica` + `ReplicaCore` + `SpreadLog` + `Leadership`, com o `Ticker` e o consumidor desligados até a réplica ser líder. Arranca o servidor gRPC. O shutdown hook sai do grupo Spread (as outras réplicas recebem a vista nova) e fecha as ligações. |
| `SchedulerState.java` | Estado: tarefas (definição, `t0`, `k`) e execuções. Muda só por operações idempotentes: `Register`, `Dispatched` (cria a execução e, se for a ocorrência periódica k, avança o `k`), `Finished` (DONE/FAILED). `overdue(agora)` devolve as ocorrências em atraso. `snapshot()`/`install()` copiam e instalam o estado completo (state transfer). `maxTaskNumber(réplica)` dá o maior número já usado nos ids dessa réplica. Sem dependências externas. |
| `StateLog.java` | Interface do caminho das operações: `submit(op)` devolve um future que conclui quando a operação foi aplicada. |
| `LocalLog.java` | `StateLog` das fases 1–2: aplica de imediato. |
| `SpreadLog.java` | `StateLog` da fase 3: delega no `ReplicaCore`, que difunde a operação e conclui o future quando ela é entregue nesta réplica. |
| `ReplicaCore.java` | Lógica da réplica no grupo, sem Spread (o transporte é injetado): aplica as operações pela ordem de entrega e conclui os futures da origem; trata as vistas (com o `GroupView`), envia o estado a quem entra, guarda as operações enquanto espera pelo seu estado e instala-o; decide a liderança (pronta + nome mais baixo + quórum) e avisa o `Leadership`; passa os `TRIGGER` ao líder. |
| `GroupView.java` | Vista do grupo e regras de liderança, lógica pura: membros ordenados por nome, quem entrou e saiu, quórum (maioria das réplicas configuradas), líder. |
| `GroupMessage.java` | Mensagens do grupo: `OP` (REGISTER, DISPATCHED ou FINISHED, com a origem e um id de pedido), `TRIGGER(taskId, scheduledTime)` e `STATE(snapshot)`. |
| `GroupCodec.java` | Converte as mensagens do grupo de e para JSON (Gson), para enviar no Spread; rejeita mensagens inválidas. |
| `SpreadReplica.java` | Ligação ao Spread: liga ao daemon com o nome da réplica como nome privado (máx. 10 caracteres), entra no grupo `sched`, difunde com SAFE, envia o `STATE` por unicast para o grupo privado do membro (`#s2#daemon`). O listener só passa mensagens e vistas regulares do grupo à thread de estado, e apanha todas as exceções (uma exceção no callback terminava a receção do Spread, como no `SafeListener` do lab07). |
| `Leadership.java` | Ações ao ganhar ou perder a liderança: `Ticker.setEnabled` e `ResultConsumer.start/stop`; executa os `TRIGGER` no líder. |
| `Ticker.java` | Ciclo de disparo (enunciado 2.2): a cada segundo, se estiver ligado, publica cada ocorrência em atraso e só depois submete `Dispatched`. `triggerNow` (modo single) e `fireTrigger` (líder, modo spread) disparam uma ocorrência extra sem mexer no `k`. O `inFlight` evita publicar duas vezes a mesma ocorrência enquanto o `Dispatched` circula no grupo; é limpo quando a réplica deixa de ser líder. |
| `JobPublisher.java` | Publica o job no exchange `jobs` (routing key = tipo, persistente) e espera a confirmação do broker. |
| `ResultConsumer.java` | Consome `results` com ack manual: submete `Finished`, espera que seja aplicado (na fase 3: difundido e entregue) e só depois faz o ack. `start`/`stop` ligam e desligam o consumo conforme a liderança. |
| `SchedulerService.java` | As 5 operações gRPC. Valida o `RegisterTask` (tipo, intervalo, `input_dir` só `input/...` e, com `--data-root`, que a diretoria existe) e gera o id `réplica-N`, continuando a numeração dos ids que já existam no estado (uma réplica que reinicia com o mesmo nome não repete ids). O `TriggerNow` usa a estratégia do modo (publicar logo ou difundir `TRIGGER`). Enquanto a réplica não tem estado responde `UNAVAILABLE`. |
| `ExecutionWatchers.java` | Clientes do `WatchExecutions`: envia-lhes cada mudança de execução (em todas as réplicas, porque todas aplicam as operações). |
| `Protos.java` | Converte o estado nas mensagens do contrato gRPC. |
| `libs/spread-5.0.1.jar` | Biblioteca Java do Spread (não está no Maven Central). |
| `src/test/.../SchedulerStateCheck.java` | 42 verificações do estado, sem bibliotecas: exemplo da secção 2.2, ticks atrasados, TriggerNow, idempotência, snapshot/install. |
| `src/test/.../ReplicaCoreCheck.java` | 23 verificações do `ReplicaCore` com um grupo simulado (ordem total + vistas como pontos de sincronização): arranque, registos em réplicas diferentes, réplica que entra a meio de operações, TRIGGER só no líder, falha do líder, perda de quórum, regresso de uma réplica com o mesmo nome, STATE repetido. |
| `build.gradle.kts` / `settings.gradle.kts` | Build com o plugin shadow; dependências do contrato, do cronCommon e do jar do Spread. |

## Compilar e executar

```bash
./gradlew shadowJar
# fases 1–2
java -jar build/libs/schedulerApp-1.0-jar-with-dependencies.jar --name s1 --port 9000 [--reset-queues]
# fase 3: 3 réplicas (um daemon Spread a correr; na mesma máquina, portos gRPC diferentes)
java -jar build/libs/schedulerApp-1.0-jar-with-dependencies.jar --mode spread --name s1 --port 9001 --spread localhost:4803
java -jar build/libs/schedulerApp-1.0-jar-with-dependencies.jar --mode spread --name s2 --port 9002 --spread localhost:4803
java -jar build/libs/schedulerApp-1.0-jar-with-dependencies.jar --mode spread --name s3 --port 9003 --spread localhost:4803
```

| Argumento | Por omissão | Significado |
|---|---|---|
| `--name` | `s1` | Nome da réplica: prefixo dos ids das tarefas e, na fase 3, nome privado no Spread (único, máx. 10 caracteres) |
| `--port` | `9000` | Porto gRPC |
| `--rabbit` | `amqp://guest:guest@localhost:5672` | Broker RabbitMQ |
| `--reset-queues` | — | Esvazia as filas ao arrancar (só na primeira réplica, antes de haver tarefas) |
| `--mode` | `single` | `single` (fases 1–2) ou `spread` (fase 3) |
| `--spread` | `localhost:4803` | Daemon Spread a que a réplica se liga |
| `--group` | `sched` | Nome do grupo Spread |
| `--replicas` | `3` | Réplicas configuradas (quórum = maioria) |
| `--data-root` | — (não verifica) | Fase 4: pasta de dados partilhada (`/data`). O `RegisterTask` rejeita com `INVALID_ARGUMENT` um `input_dir` que não exista lá (enunciado 2.1). Sem este argumento o agendador não precisa de acesso aos dados |

Testes sem bibliotecas (a partir de `schedulerApp/`):

```bash
javac -d /tmp/check src/main/java/cron/scheduler/{SchedulerState,StateLog,GroupView,GroupMessage,ReplicaCore,SpreadLog}.java src/test/java/cron/scheduler/*.java
java -cp /tmp/check cron.scheduler.SchedulerStateCheck
java -cp /tmp/check cron.scheduler.ReplicaCoreCheck
```

## Limitações conhecidas

- Um `TriggerNow` perde-se se o líder falhar no instante em que o recebe (aceite no enunciado, 5.1).
- O estado só existe em memória: perde-se se as 3 réplicas falharem ao mesmo tempo (aceite no enunciado, 5.4).
- Partições de rede (vistas `NETWORK` do Spread) só estão protegidas pelo quórum; não há reconciliação de estados divergentes.
- Quando uma réplica com nome mais baixo volta a entrar, o líder atual cede logo a liderança e há um intervalo curto sem líder até ela receber o estado; as ocorrências desse intervalo são disparadas com atraso, com o `scheduledTime` original.
