# Execução nas 3 VMs (GCP) — 14/12/2026

Registo das saídas recolhidas durante as demonstrações nas VMs `tp02-vm01`, `tp02-vm02` e `tp02-vm03`
(europe-north2-b). Os logs completos estão em `~/evid/` de cada VM e do portátil.

## Configuração

| VM | IP interno | Daemon Spread | Agendador | Worker | Outros |
|---|---|---|---|---|---|
| tp02-vm01 | 10.226.0.4 | vm1 | s1 (`--reset-queues`) | w1 | RabbitMQ (`rabbitmq:management`, utilizador `tp2`) |
| tp02-vm02 | 10.226.0.5 | vm2 | s2 | w2 | |
| tp02-vm03 | 10.226.0.6 | vm3 | s3 | w3 | |

- Volume GlusterFS `tp2vol` (`replica 3`), montado em `/data` nas 3 VMs.
- Clientes no portátil: cliente A (WatchExecutions) ligado ao s3; cliente B (pedidos) ligado ao s2.
- RabbitMQ: `amqp://tp2:tp2pass@tp02-vm01:5672`.

Comandos usados:

```bash
# Spread (em cada VM, com vm1/vm2/vm3)
nohup spread -n vm2 -c ~/spread.conf > /tmp/spread.out 2>&1 &

# Agendador (s1 na vm01; s2 e s3 sem --reset-queues)
script -q -f -c "java -jar ~/scheduler.jar --mode spread --name s1 --port 9000 --rabbit amqp://tp2:tp2pass@tp02-vm01:5672 --data-root /data --reset-queues" ~/evid/s1.log

# Worker (w1/w2/w3)
script -q -f -c "java -jar ~/worker.jar --name w1 --rabbit amqp://tp2:tp2pass@tp02-vm01:5672 --data-root /data" ~/evid/w1.log

# Cliente (portátil)
script -q ~/evid/client-watch.log java -jar clientApp/build/libs/clientApp-1.0-jar-with-dependencies.jar <IP_EXTERNO_VM03> 9000
```

## Fase 4 — Spread: membership com os 3 daemons (vm02)

```
Membership id is ( -291382398, 1797259686)
--------------------
Configuration at vm2 is:
Num Segments 3
        1       [10.226.0.4]:4803
                vm1                     10.226.0.4      ID: 4003584898
        1       [10.226.0.5]:4803
                vm2                     10.226.0.5      ID: 3799338277
        1       [10.226.0.6]:4803
                vm3                     10.226.0.6      ID: 2708098088
====================
```

## Fase 3 — Arranque das 3 réplicas: líder, quórum e transferência de estado

s1 (vm01):
```
Filas esvaziadas (--reset-queues).
[spread] s1 ligado ao daemon localhost:4803 (grupo privado #s1#vm1)
Réplica s1 no grupo sched (3 réplicas configuradas, quórum 2)
[grupo s1] vista [s1] (quórum 2/3, líder nenhum), entrou [s1]
[grupo s1] pronta: primeiro membro do grupo, estado vazio
Agendador s1 (spread): gRPC no porto 9000, RabbitMQ em amqp://tp2:***@tp02-vm01:5672, input_dir verificado em /data
[grupo s1] vista [s1, s2] (quórum 2/3, líder s1), entrou [s2]
[grupo s1] estado enviado a s2
[grupo s1] PASSOU A LÍDER
[s1] líder: dispara tarefas e consome results
[grupo s1] vista [s1, s2, s3] (quórum 2/3, líder s1), entrou [s3]
[grupo s1] estado enviado a s3
```

s2 (vm02):
```
[spread] s2 ligado ao daemon localhost:4803 (grupo privado #s2#vm2)
Réplica s2 no grupo sched (3 réplicas configuradas, quórum 2)
[grupo s2] vista [s1, s2] (quórum 2/3, líder s1), entrou [s1, s2]
[grupo s2] à espera do estado de um membro atual
[grupo s2] pronta: estado recebido de s1 (0 tarefas, 0 execuções, 0 operações guardadas)
Agendador s2 (spread): gRPC no porto 9000, RabbitMQ em amqp://tp2:***@tp02-vm01:5672, input_dir verificado em /data
[grupo s2] vista [s1, s2, s3] (quórum 2/3, líder s1), entrou [s3]
[grupo s2] estado enviado a s3
```

s3 (vm03):
```
[spread] s3 ligado ao daemon localhost:4803 (grupo privado #s3#vm3)
Réplica s3 no grupo sched (3 réplicas configuradas, quórum 2)
[grupo s3] vista [s1, s2, s3] (quórum 2/3, líder s1), entrou [s1, s2, s3]
[grupo s3] à espera do estado de um membro atual
[grupo s3] pronta: estado recebido de s1 (0 tarefas, 0 execuções, 0 operações guardadas)
Agendador s3 (spread): gRPC no porto 9000, RabbitMQ em amqp://tp2:***@tp02-vm01:5672, input_dir verificado em /data
```

Notas: o líder só existe com quórum (2/3); quando s3 entrou, os dois membros antigos (s1 e s2) enviaram-lhe
o estado e s3 instalou o primeiro (de s1).

## Fluxo completo: tarefa registada numa réplica que não é líder

Cliente B (ligado ao s2):
```
Tipo (report, archive, checksum)? report
Intervalo em segundos? 20
Diretoria de entrada, relativa a /data (...)? input/sales
Tarefa registada: s2-1
```

Cliente A (WatchExecutions, ligado ao s3):
```
  [watch] s2-1-1797260839          DISPATCHED planeada 15:07:19
  [watch] s2-1-1797260839          DONE       planeada 15:07:19  resultado=results/s2-1/1797260839
  [watch] s2-1-1797260859          DISPATCHED planeada 15:07:39
  [watch] s2-1-1797260859          DONE       planeada 15:07:39  resultado=results/s2-1/1797260859
```

s1 (líder):
```
15:07:19  publish jobs.report   execId=s2-1-1797260839        scheduled=15:07:19 atraso=0s
[results] s2-1-1797260839 DONE
15:07:39  publish jobs.report   execId=s2-1-1797260859        scheduled=15:07:39 atraso=0s
[results] s2-1-1797260859 DONE
15:07:59  publish jobs.report   execId=s2-1-1797260879        scheduled=15:07:59 atraso=0s
[results] s2-1-1797260879 DONE
```

## Fase 1/2 — Repartição dos jobs pelos 3 workers (round-robin)

Do print dos 3 terminais dos workers (guardar o print em `prints/`):

| Hora | execId | Worker | VM |
|---|---|---|---|
| 15:08:40 | s2-1-1797260919 | w2 | vm02 |
| 15:09:00 | s2-1-1797260939 | w3 | vm03 |
| 15:09:20 | s2-1-1797260959 | w1 | vm01 |
| 15:09:40 | s2-1-1797260979 | w2 | vm02 |
| 15:10:00 | s2-1-1797260999 | w3 | vm03 |
| 15:10:20 | s2-1-1797261019 | w1 | vm01 |

Excerto (w1):
```
15:11:19 [w1] job s2-1-1797261079 (report)
[w1]   contentor job-s2-1-1797261079: tp2-tasks:1.0 report --input input/sales --output results/s2-1/1797261079
[w1]   código 0, resultado em results/s2-1/1797261079 {"type": "report", "input": "input/sales", "started_at": "2026-12-14T15:11:20Z", "finished_at": "2026-12-14T15:11:20Z", "elapsed_seconds": 0.011, "files": 3, "rows": 150, "products": 6}
15:11:20 [w1] s2-1-1797261079 -> DONE (ack)
```

## Fase 4 — Gluster: resultados escritos noutras VMs vistos na vm03

`~/evid/fase4-gluster-results.txt` (vm03). Os resultados `1797260919`/`…979` foram escritos pelo w2 (vm02) e
`1797260959` pelo w1 (vm01).

```
tp02-vm03
localhost:/tp2vol  8.7G  6.5G  2.3G  75% /data

Volume Name: tp2vol
Type: Replicate
Volume ID: 0d39a1af-11e5-4a90-baab-e5334a3a1640
Status: Started
Number of Bricks: 1 x 3 = 3
Transport-type: tcp
Bricks:
Brick1: tp02-vm01:/bricks/tp2vol
Brick2: tp02-vm02:/bricks/tp2vol
Brick3: tp02-vm03:/bricks/tp2vol

/data/results/s2-1:
1797260839
1797260859
1797260879
1797260899
1797260919
1797260939
1797260959
1797260979
1797260999

/data/results/s2-1/1797260839:
report.csv
summary.json

product,quantity,revenue
auscultadores,330,16467.00
cabo-hdmi,239,1909.61
monitor,195,34905.00
portatil,133,119567.00
rato,314,3925.00
teclado,321,7992.90
```

## Fase 2 — Os três tipos, validação e tarefa que falha

Cliente B (ligado ao s2):
```
Tipo (report, archive, checksum)? archive
Intervalo em segundos? 25
Diretoria de entrada (...)? input/documents
Tarefa registada: s2-2

Tipo (report, archive, checksum)? chechsum
Intervalo em segundos? 30
Diretoria de entrada (...)? input/documents
Erro: INVALID_ARGUMENT - tipo inválido 'chechsum' (válidos: [report, archive, checksum])

Tipo (report, archive, checksum)? report
Intervalo em segundos? 30
Diretoria de entrada (...)? input/documents
Tarefa registada: s2-3

Tipo (report, archive, checksum)? report
Intervalo em segundos? 20
Diretoria de entrada (...)? input/nãoexiste
Erro: INVALID_ARGUMENT - input_dir não existe na pasta de dados: input/nãoexiste (procurado em /data/input/nãoexiste)
```

(`checksum` registado depois como `s2-4`.)

Tarefa que falha — `report` sobre `input/documents` (não tem CSV), `ListExecutions s2-3`:
```
  s2-3-1797261216          FAILED     planeada 15:13:36  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  s2-3-1797261246          FAILED     planeada 15:14:06  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  s2-3-1797261276          FAILED     planeada 15:14:36  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  s2-3-1797261306          FAILED     planeada 15:15:06  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  s2-3-1797261336          FAILED     planeada 15:15:36  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  s2-3-1797261366          FAILED     planeada 15:16:06  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  s2-3-1797261396          FAILED     planeada 15:16:36  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  s2-3-1797261426          FAILED     planeada 15:17:06  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
8 execução(ões).
```

`checksum`, `ListExecutions s2-4`:
```
  s2-4-1797261311          DONE       planeada 15:15:11  resultado=results/s2-4/1797261311
  s2-4-1797261341          DONE       planeada 15:15:41  resultado=results/s2-4/1797261341
  s2-4-1797261371          DONE       planeada 15:16:11  resultado=results/s2-4/1797261371
  s2-4-1797261401          DONE       planeada 15:16:41  resultado=results/s2-4/1797261401
  s2-4-1797261431          DONE       planeada 15:17:11  resultado=results/s2-4/1797261431
  s2-4-1797261461          DONE       planeada 15:17:41  resultado=results/s2-4/1797261461
6 execução(ões).
```

## TriggerNow enviado a uma réplica que não é líder (s2)

Cliente B (ligado ao s2):
```
2
Id da tarefa? s2-1
Execução criada: s2-1-1797261612
```
(repetido mais tarde: `Execução criada: s2-1-1797261747`)

Cliente A (WatchExecutions, ligado ao s3). A execução extra `…612` (15:20:12) fica fora do ciclo da `s2-1`
(segundos :19/:39/:59), e a ocorrência seguinte do ciclo (`…619`, 15:20:19) continua igual:
```
  [watch] s2-2-1797261611          DONE       planeada 15:20:11  resultado=results/s2-2/1797261611
  [watch] s2-1-1797261612          DONE       planeada 15:20:12  resultado=results/s2-1/1797261612
  [watch] s2-1-1797261619          DISPATCHED planeada 15:20:19
  [watch] s2-1-1797261619          DONE       planeada 15:20:19  resultado=results/s2-1/1797261619
  [watch] s2-2-1797261636          DISPATCHED planeada 15:20:36
  [watch] s2-3-1797261636          DISPATCHED planeada 15:20:36
  [watch] s2-3-1797261636          FAILED     planeada 15:20:36  erro=código 1: ERRO: report: nenhum ficheiro CSV em /data/input/documents
  [watch] s2-2-1797261636          DONE       planeada 15:20:36  resultado=results/s2-2/1797261636
```

Excerto de um worker (archive e checksum):
```
... "elapsed_seconds": 0.063, "files": 11, "bytes": 131192}
15:19:22 [w1] s2-2-1797261561 -> DONE (ack)
15:19:41 [w1] job s2-4-1797261581 (checksum)
```

## Recomeço (run2): as 3 réplicas foram paradas

Às 15:25 as três réplicas foram paradas por engano (Ctrl+C nos terminais dos agendadores). Como o estado só
existe em memória, as tarefas perderam-se (limitação aceite no enunciado, 5.4). Na fila `results` ficou uma
mensagem sem consumidor, porque não havia líder:

```
name    messages        consumers
results 1       0
jobs.archive    0       4
jobs.checksum   0       4
jobs.report     0       4
```

Tudo foi relançado em segundo plano (`nohup ... > ~/evid/<nome>-run2.log`), com s1 de novo líder:

```
[grupo s1] vista [s1] (quórum 2/3, líder nenhum), entrou [s1]
[grupo s1] pronta: primeiro membro do grupo, estado vazio
[grupo s1] vista [s1, s2] (quórum 2/3, líder s1), entrou [s2]
[grupo s1] PASSOU A LÍDER
[grupo s1] vista [s1, s2, s3] (quórum 2/3, líder s1), entrou [s3]
```

Tarefa registada de novo: `s2-1` (`report`, 20 s, `input/sales`).

## Fase 2 — Reentrega de um job (worker morto com `kill -9`)

Workers w1, w2 e w3 parados; na vm02 lançado `wlong` com `--duration 40` e morto com `pkill -9` a meio do job.

`~/evid/wlong.log` (vm02):
```
Worker wlong pronto: imagem tp2-tasks:1.0, dados em /data, duration=40s
15:39:05 [wlong] job s2-1-1797262734 (report)
[wlong]   contentor job-s2-1-1797262734: tp2-tasks:1.0 report --input input/sales --output results/s2-1/1797262734 --duration 40
```
(`[3]   Killed   nohup java -jar ~/worker.jar --name wlong --duration 40 ...`)

`~/evid/w2b.log` (vm02) — o mesmo `execId` é reentregue, o contentor órfão é removido e a tarefa conclui;
a seguir são tratados os jobs que se acumularam na fila enquanto não havia worker livre:
```
Worker w2b pronto: imagem tp2-tasks:1.0, dados em /data
15:39:51 [w2b] job s2-1-1797262734 (report)  ** REENTREGA **
[w2b]   removido contentor anterior job-s2-1-1797262734 (job reentregue)
[w2b]   contentor job-s2-1-1797262734: tp2-tasks:1.0 report --input input/sales --output results/s2-1/1797262734
[w2b]   código 0, resultado em results/s2-1/1797262734 {"type": "report", "input": "input/sales", "started_at": "2026-12-14T15:39:52Z", "finished_at": "2026-12-14T15:39:52Z", "elapsed_seconds": 0.013, "files": 3, "rows": 150, "products": 6}
15:39:52 [w2b] s2-1-1797262734 -> DONE (ack)
15:39:52 [w2b] job s2-1-1797262754 (report)
15:39:53 [w2b] s2-1-1797262754 -> DONE (ack)
15:39:53 [w2b] job s2-1-1797262774 (report)
15:39:53 [w2b] s2-1-1797262774 -> DONE (ack)
15:39:54 [w2b] job s2-1-1797262794 (report)
15:39:55 [w2b] s2-1-1797262794 -> DONE (ack)
```

## Fase 3 — Falha do líder (s1 morto com `kill -9`)

vm01: `pkill -9 -f "name s1 "`. `~/evid/s2-run2.log` (vm02): s2 passa a líder e as ocorrências seguintes da
`s2-1` são disparadas à hora planeada:
```
[grupo s2] vista [s1, s2] (quórum 2/3, líder s1), entrou [s1, s2]
[grupo s2] vista [s1, s2, s3] (quórum 2/3, líder s1), entrou [s3]
[grupo s2] vista [s2, s3] (quórum 2/3, líder s2), saiu [s1]
[grupo s2] PASSOU A LÍDER
15:42:34  publish jobs.report   execId=s2-1-1797262954        scheduled=15:42:34 atraso=0s
15:42:54  publish jobs.report   execId=s2-1-1797262974        scheduled=15:42:54 atraso=0s
```

## Fase 3 — s1 volta ao grupo (transferência de estado)

`~/evid/s1-rejoin.log` (vm01), sem `--reset-queues`:
```
[grupo s1] vista [s1, s2, s3] (quórum 2/3, líder s1), entrou [s1, s2, s3]
[grupo s1] à espera do estado de um membro atual
[grupo s1] pronta: estado recebido de s2 (1 tarefas, 16 execuções, 0 operações guardadas)
[grupo s1] PASSOU A LÍDER
```
s1 recebe o estado do líder atual (s2) e, por ter o nome mais baixo, volta a ser líder.

## Por recolher

- [x] Listagem de `results/s2-2` e `results/s2-4` (`~/evid/fase2-tipos.txt`, vm03)
- [x] Linha do s1 com o `publish` do TriggerNow: `grep -h 1797261612 ~/evid/s1.log` (vm01)
- [x] Demo 3: `TriggerNow` enviado ao s2 (não líder)
- [x] Demo 4: reentrega com `--duration 40` e `pkill -9`
- [x] Demo 5: falha do líder s1
- [x] Demo 6: s1 volta ao grupo (transferência de estado)
- [ ] Prints: 3 workers, consola do RabbitMQ (Queues, Exchanges)
- [x] Download de `~/evid` das 3 VMs e do portátil
