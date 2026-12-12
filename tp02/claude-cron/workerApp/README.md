# workerApp — worker

O worker recebe jobs das filas `jobs.<tipo>`, executa cada um num contentor da imagem `tp2-tasks:1.0` e publica o
estado da execução (DONE ou FAILED) no exchange `results`. Não tem estado: podem correr quantos workers se quiser, e
o RabbitMQ reparte os jobs entre eles.
Fase 2: execução real das tarefas. O modo da fase 1 (só escrever o comando) continua disponível com `--dry-run`.

## Lugar na arquitetura

```
  clientApp ──gRPC──► schedulerApp ──► exchange jobs (direct) ──► jobs.report / jobs.archive / jobs.checksum
                            ▲                                                   │
                            │                                                   ▼
                       fila results ◄── exchange results (fanout) ◄──── ┌──────────────────────┐      ┌──────────────┐
                                                                        │  workerApp  (aqui)   │ ───► │ contentor    │
                                                                        └──────────────────────┘      │ tp2-tasks    │
                                                                                   │                  └──────────────┘
                                                                                   └──── pasta de dados (/data) ◄──┘
```

Depende de `cronCommon` (mensagens, topologia, validação do `input_dir`) e da biblioteca docker-java (a mesma do TP1).
Não usa gRPC.

## Arquitetura interna

```
 RabbitMQ jobs.<tipo> ──► JobConsumer ──► JobExecutor.execute(job) ──► ResultMessage
                              │             ContainerExecutor (fase 2)        │
                              │             DryRunExecutor (--dry-run)         ▼
                              └── ack do job ◄── confirmação ◄── publicar no exchange results
```

Regras (enunciado 3.3 e 4.2):
- **Ack manual:** o job só sai da fila depois de tratado. Se o worker morrer antes do ack, o RabbitMQ entrega-o a outro worker.
- **Publicar o estado e só depois fazer o ack.** Se o worker morrer entre os dois, o estado chega repetido e o agendador ignora-o.
- **Uma tarefa que falha não é repetida:** publica-se FAILED e faz-se o ack.
- **Um erro de infraestrutura não é uma falha da tarefa:** se o Docker não responder ou não for possível criar a diretoria, o job volta à fila (nack com reposição, depois de 2 s) e nenhum estado é publicado.
- **`basicQos(1, true)`:** no máximo um job sem ack em todo o canal, mesmo a consumir as três filas. Assim um worker ocupado não retém jobs que outros workers livres podiam executar.

### Execução de um job (`ContainerExecutor`)

Equivale a (enunciado 4.2):

```bash
mkdir -p <data-root>/results/<taskId>/<scheduledTime>
docker rm -f job-<execId>
docker run --name job-<execId> -v <data-root>:/data tp2-tasks:1.0 <tipo> --input <input_dir> --output results/<taskId>/<scheduledTime>
docker rm -f job-<execId>
```

1. **Diretoria de resultado** `results/<taskId>/<scheduledTime>`: depende só do `execId`, por isso uma reentrega reescreve a mesma diretoria e não há dois resultados para o mesmo `execId`.
2. **`docker rm -f job-<execId>` antes de lançar:** um worker que morre a meio deixa o contentor a correr. Sem esta remoção, o novo contentor não arrancava (nome ocupado) ou ficavam dois a escrever na mesma diretoria.
3. **Contentor:** criado com o docker-java, com a pasta de dados montada em `/data` e os caminhos `--input`/`--output` relativos a `/data`. Espera-se pelo fim (`waitContainer`) e lê-se o stdout e o stderr (`logContainer`).
4. **Estado pelo código de saída** (README da imagem): `0` → DONE com `result_path = results/<taskId>/<scheduledTime>`; `1` (falha, inclui `--fail` e `input_dir` inexistente), `2` (argumentos inválidos) ou `143` (SIGTERM) → FAILED com o stderr no campo `error`.
5. **O contentor é sempre removido** no fim, mesmo em erro.

O contentor corre como root (como no comando do enunciado), para poder reescrever a diretoria de resultado de uma reentrega vinda de outro worker ou de outra VM.

## Ficheiros

| Ficheiro | O que faz |
|---|---|
| `Worker.java` | Ponto de entrada (`main`). Lê os argumentos, valida os tipos e a pasta de dados (tem de ter `input/` e `results/`), cria o cliente Docker como no TP1 (`DOCKER_HOST` ou o socket/named pipe por omissão) e confirma que a imagem existe (é construída localmente, não está num registry). Liga ao RabbitMQ, declara a topologia e arranca o `JobConsumer` com o executor certo. O shutdown hook fecha as ligações: o job em curso, sem ack, volta à fila. |
| `JobConsumer.java` | Consome as filas dos tipos pedidos com ack manual e `basicQos(1, true)`. Por job: lê o JSON (descarta mensagens inválidas), assinala reentregas (`** REENTREGA **`), chama o executor, publica o estado no exchange `results` com confirmação do broker e só depois faz o ack. Se a publicação falhar ou houver um erro de infraestrutura, repõe o job na fila. Usa dois canais: um para consumir e fazer os acks, outro para publicar os estados. |
| `JobExecutor.java` | Interface "executar um job e devolver o estado a publicar". Separa o protocolo de mensagens (no `JobConsumer`) da forma de executar. |
| `ContainerExecutor.java` | Executor da fase 2: os passos descritos acima, com a biblioteca docker-java. Verifica outra vez o `input_dir` (só `input/...`): se for inválido devolve FAILED sem lançar o contentor. O erro guardado é limitado a 1000 caracteres. |
| `DryRunExecutor.java` | Executor da fase 1 (`--dry-run`): escreve o comando que executaria, espera `--duration` segundos e devolve DONE com `result_path` vazio. |
| `build.gradle.kts` | Aplicação com o plugin shadow. Depende de `isel.cron:cronCommon:1.0` e do docker-java 3.7.1 (`docker-java-core` e `docker-java-transport-httpclient5`). |
| `settings.gradle.kts` | `includeBuild` do `cronCommon`. |

## Compilar e executar

Antes: construir a imagem das tarefas, na pasta `tp02/tasks`: `docker build -t tp2-tasks:1.0 .`

```bash
./gradlew shadowJar
java -jar build/libs/workerApp-1.0-jar-with-dependencies.jar [--name w1] \
     [--rabbit amqp://guest:guest@localhost:5672] [--types report,archive,checksum] \
     [--data-root /data] [--image tp2-tasks:1.0] [--duration N] [--fail] [--dry-run]
```

| Argumento | Por omissão | Significado |
|---|---|---|
| `--data-root` | `/data` | Pasta de dados **no anfitrião**, montada em `/data` no contentor. Nas VMs é `/data` (o volume Gluster na fase 4). No PC Windows, ex.: `--data-root C:\ISEL\1_Semestre\CD\Pratica\repo\tp02\data` |
| `--image` | `tp2-tasks:1.0` | Imagem das tarefas |
| `--duration N` | 0 | A imagem espera N segundos antes de executar: tarefa longa para a demonstração da reentrega |
| `--fail` | — | As tarefas deste worker falham de propósito: demonstração de FAILED |
| `--dry-run` | — | Modo da fase 1: não lança contentores (`--duration` passa a ser a espera do worker) |
| `--sleep N` | — | Nome antigo de `--duration`, ainda aceite |

## Fases seguintes

- Fase 3: nenhuma alteração (os workers não sabem quantos agendadores há).
- Fase 4: só a configuração: `--data-root /data` com o volume Gluster montado em `/data` em cada VM.
