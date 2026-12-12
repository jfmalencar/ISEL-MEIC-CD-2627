# cronCommon — código partilhado pelo agendador e pelos workers

Biblioteca com tudo o que o agendador e os workers têm de entender da mesma maneira: o formato das mensagens que
trocam pelo RabbitMQ, a topologia (exchanges e filas) e os tipos de tarefa.

## Lugar na arquitetura

```
  clientApp ──gRPC──► schedulerApp                                  workerApp
                          │  publica JobMessage                         ▲
                          ▼                                             │
                exchange jobs (direct) ──► jobs.report / jobs.archive / jobs.checksum
                                                                        │  executa
                          ▲                                             ▼
                fila results ◄── exchange results (fanout) ◄── publica ResultMessage
                          │
                    schedulerApp

   cronCommon (aqui): JobMessage, ResultMessage, Json, Topology, TaskTypes — usados pelos dois lados
```

Se o agendador declarasse uma fila como durável e o worker não, ou se escrevessem os campos JSON com nomes
diferentes, o sistema falhava. Ter estas definições num só projeto evita isso.

Quem usa este projeto: `schedulerApp` e `workerApp`. O `clientApp` não depende dele (só fala gRPC).

## Ficheiros

| Ficheiro | O que faz |
|---|---|
| `src/main/java/cron/common/JobMessage.java` | Record do job que o agendador publica em `jobs.<tipo>`: `execId`, `taskId`, `type`, `scheduledTime`, `inputDir`. O método `resultDir()` devolve a diretoria de resultado `results/<taskId>/<scheduledTime>` (relativa a `/data`), usada pelo worker. |
| `src/main/java/cron/common/ResultMessage.java` | Record do estado que o worker publica no exchange `results`: `execId`, `taskId`, `state` (DONE ou FAILED), `worker`, `resultPath`, `error`. Tem as constantes `DONE`/`FAILED` e as fábricas `done(...)` e `failed(...)`. |
| `src/main/java/cron/common/Json.java` | Converte as mensagens de e para JSON em UTF-8 com o Gson. Os nomes dos campos Java (`execId`) passam a snake_case (`exec_id`), como nos exemplos da secção 3.4 do enunciado. Conteúdo inválido dá `IllegalArgumentException`. |
| `src/main/java/cron/common/Topology.java` | Nomes e declaração da topologia RabbitMQ (secção 3.3): exchange `jobs` direct com uma fila durável por tipo ligada pela routing key igual ao tipo; exchange `results` fanout com a fila `results`. `declare` é idempotente, por isso todos os componentes a chamam ao arrancar e a ordem de arranque não importa. `purge` esvazia as filas (opção `--reset-queues` do agendador). `connect` liga ao broker a partir de um URI `amqp://user:pass@host:5672`. `PERSISTENT_JSON` são as propriedades das mensagens: persistentes e em JSON. |
| `src/main/java/cron/common/InputDirs.java` | Regra para o `input_dir` de uma tarefa: só caminhos relativos dentro de `input/` (ex.: `input/sales`), sem `\`, `:`, `..` nem segmentos vazios. O contentor resolve os caminhos a partir de `/data` e o mesmo caminho absoluto não existe no anfitrião e no contentor, por isso só a forma relativa funciona em todo o lado. Usada pelo agendador (rejeita o registo) e pelo worker (verifica outra vez antes de lançar o contentor). |
| `src/main/java/cron/common/TaskTypes.java` | Os três tipos de tarefa predefinidos (`report`, `archive`, `checksum`) e a validação de um tipo. A lista determina as filas criadas pela `Topology`. |
| `src/main/java/cron/common/Args.java` | Leitura dos argumentos de linha de comandos no formato `--chave valor` e `--opcao`, usada pelo agendador e pelo worker. |
| `build.gradle.kts` | Biblioteca Java (`java-library`) com `amqp-client` 5.37.0 e `gson` 2.11.0 como dependências `api`, para que quem depende do cronCommon as receba também. Coordenadas: `isel.cron:cronCommon:1.0`. |
| `settings.gradle.kts` | Nome do projeto (`cronCommon`), usado pelo `includeBuild` das apps. |

## Exemplos das mensagens (JSON)

```json
// jobs.<tipo>  (JobMessage)
{"exec_id":"s1-1-1761566400","task_id":"s1-1","type":"report","scheduled_time":1761566400,"input_dir":"input/sales"}

// results  (ResultMessage)
{"exec_id":"s1-1-1761566400","task_id":"s1-1","state":"DONE","worker":"w2","result_path":"","error":""}
```

## Compilar

Não é preciso compilar à parte: o `schedulerApp` e o `workerApp` têm `includeBuild("../cronCommon")`.
Para o compilar sozinho: `./gradlew build`.
