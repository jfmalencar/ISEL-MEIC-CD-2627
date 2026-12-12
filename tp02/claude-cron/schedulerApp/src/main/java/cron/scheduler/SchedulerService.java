package cron.scheduler;

import cron.common.InputDirs;
import cron.common.TaskTypes;
import cron.grpc.Empty;
import cron.grpc.ExecId;
import cron.grpc.Execution;
import cron.grpc.SchedulerGrpc;
import cron.grpc.TaskDef;
import cron.grpc.TaskId;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * Implementação do contrato gRPC (enunciado 3.2).
 * O RegisterTask valida o tipo, o intervalo e o input_dir (só input/..., ver InputDirs; com --data-root, que existe).
 *
 * Os handlers correm nas threads do gRPC, mas tudo o que lê ou altera o estado é executado na thread de estado
 * (onState), tal como os ticks. Assim não há corridas entre pedidos, ticks e resultados.
 * Os erros são enviados com Status (CD-04.2 p19): um Throwable simples chegaria ao cliente como UNKNOWN.
 */
public final class SchedulerService extends SchedulerGrpc.SchedulerImplBase {

    private static final long STATE_TIMEOUT_S = 30;

    /**
     * Como se executa um TriggerNow (corre na thread de estado, depois de confirmar que a tarefa existe).
     * Fases 1–2: o Ticker publica logo. Fase 3: a réplica difunde TRIGGER e só o líder publica (enunciado 5.1).
     */
    public interface Trigger {
        String trigger(String taskId) throws Exception;
    }

    private final String replicaName;
    private final SchedulerState state;
    private final StateLog log;
    private final Trigger trigger;
    private final BooleanSupplier ready;     // fase 3: false até a réplica receber o estado (state transfer)
    private final ExecutorService stateThread;
    private final ExecutionWatchers watchers;
    // fase 4: pasta de dados partilhada (/data, volume Gluster) para confirmar que o input_dir existe; null = não verifica
    private final Path dataRoot;
    // id = nome da réplica + contador local: único sem coordenação, mesmo com várias réplicas (enunciado 5.1).
    // Só usado na thread de estado; continua a partir dos ids que já existem no estado (réplica que reinicia).
    private int nextTaskNumber = 1;

    public SchedulerService(String replicaName, SchedulerState state, StateLog log, Trigger trigger,
                            BooleanSupplier ready, ExecutorService stateThread, ExecutionWatchers watchers,
                            Path dataRoot) {
        this.replicaName = replicaName;
        this.state = state;
        this.log = log;
        this.trigger = trigger;
        this.ready = ready;
        this.stateThread = stateThread;
        this.watchers = watchers;
        this.dataRoot = dataRoot;
    }

    @Override
    public void registerTask(TaskDef req, StreamObserver<TaskId> obs) {
        try {
            if (!TaskTypes.isValid(req.getType())) {
                throw invalid("tipo inválido '" + req.getType() + "' (válidos: " + TaskTypes.ALL + ")");
            }
            if (req.getIntervalSeconds() <= 0) {
                throw invalid("interval_seconds tem de ser > 0");
            }
            // só caminhos relativos dentro de input/ (ex.: input/sales): ver InputDirs
            String inputProblem = InputDirs.problem(req.getInputDir());
            if (inputProblem != null) {
                throw invalid(inputProblem);
            }
            // fase 4 (enunciado 2.1): com /data montado, confirmar já que a diretoria de entrada existe. Sem isto, um
            // input_dir inexistente só era detetado no worker e cada execução da tarefa terminava em FAILED
            if (dataRoot != null) {
                Path input = dataRoot.resolve(InputDirs.normalize(req.getInputDir()));
                if (!Files.isDirectory(input)) {
                    throw invalid("input_dir não existe na pasta de dados: " + InputDirs.normalize(req.getInputDir())
                            + " (procurado em " + input + ")");
                }
            }
            long t0 = Ticker.nowSeconds();   // t0 fixado uma única vez, por quem recebe o pedido
            SchedulerState.TaskDefinition[] created = new SchedulerState.TaskDefinition[1];
            // o future só conclui quando o REGISTER é entregue (fase 3: difundido ao grupo); espera-se fora da thread de estado
            onState(() -> {
                int n = Math.max(nextTaskNumber, state.maxTaskNumber(replicaName) + 1);
                nextTaskNumber = n + 1;
                created[0] = new SchedulerState.TaskDefinition(replicaName + "-" + n, req.getType(),
                        req.getIntervalSeconds(), InputDirs.normalize(req.getInputDir()));
                return log.submit(new SchedulerState.Register(created[0], t0));
            }).get(STATE_TIMEOUT_S, TimeUnit.SECONDS);
            SchedulerState.TaskDefinition def = created[0];
            String id = def.id();
            System.out.printf("[grpc] RegisterTask %s (%s, de %d em %d s, %s)%n",
                    id, def.type(), def.intervalSeconds(), def.intervalSeconds(), def.inputDir());
            obs.onNext(TaskId.newBuilder().setId(id).build());
            obs.onCompleted();
        } catch (Exception e) {
            obs.onError(toStatus(e));
        }
    }

    @Override
    public void triggerNow(TaskId req, StreamObserver<ExecId> obs) {
        try {
            String execId = onState(() -> {
                if (!state.hasTask(req.getId())) {
                    throw notFound(req.getId());
                }
                return trigger.trigger(req.getId());
            });
            obs.onNext(ExecId.newBuilder().setId(execId).build());
            obs.onCompleted();
        } catch (Exception e) {
            obs.onError(toStatus(e));
        }
    }

    @Override
    public void listTasks(Empty req, StreamObserver<TaskDef> obs) {
        try {
            List<SchedulerState.TaskDefinition> tasks = onState(state::listTasks);
            for (SchedulerState.TaskDefinition t : tasks) {
                obs.onNext(Protos.toProto(t));
            }
            obs.onCompleted();
        } catch (Exception e) {
            obs.onError(toStatus(e));
        }
    }

    @Override
    public void listExecutions(TaskId req, StreamObserver<Execution> obs) {
        try {
            List<SchedulerState.ExecutionRecord> execs = onState(() -> {
                if (!state.hasTask(req.getId())) {
                    throw notFound(req.getId());
                }
                return state.listExecutions(req.getId());
            });
            for (SchedulerState.ExecutionRecord e : execs) {
                obs.onNext(Protos.toProto(e));
            }
            obs.onCompleted();   // ListExecutions termina; WatchExecutions é que fica aberto
        } catch (Exception e) {
            obs.onError(toStatus(e));
        }
    }

    @Override
    public void watchExecutions(Empty req, StreamObserver<Execution> obs) {
        try {
            onState(() -> null);    // só para confirmar que a réplica já tem o estado
        } catch (Exception e) {
            obs.onError(toStatus(e));
            return;
        }
        // o stream fica aberto: não se chama onCompleted aqui
        watchers.add((ServerCallStreamObserver<Execution>) obs);
    }

    // ------------------------------------------------------------------ auxiliares

    /**
     * Executa na thread de estado e espera pelo resultado. Se a réplica ainda não tem o estado (fase 3, réplica que
     * acabou de entrar), responde UNAVAILABLE: o enunciado pede o state transfer antes de responder a pedidos.
     */
    private <T> T onState(Callable<T> work) throws Exception {
        Callable<T> checked = () -> {
            if (!ready.getAsBoolean()) {
                throw Status.UNAVAILABLE.withDescription("a réplica " + replicaName
                        + " ainda está a receber o estado do grupo; tente daqui a pouco").asRuntimeException();
            }
            return work.call();
        };
        try {
            return stateThread.submit(checked).get(STATE_TIMEOUT_S, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }

    private static StatusRuntimeException invalid(String msg) {
        return Status.INVALID_ARGUMENT.withDescription(msg).asRuntimeException();
    }

    private static StatusRuntimeException notFound(String taskId) {
        return Status.NOT_FOUND.withDescription("tarefa inexistente: " + taskId).asRuntimeException();
    }

    private static StatusRuntimeException toStatus(Exception e) {
        if (e instanceof StatusRuntimeException sre) {
            return sre;
        }
        if (e instanceof TimeoutException) {
            return Status.DEADLINE_EXCEEDED.withDescription("o agendador não respondeu a tempo").asRuntimeException();
        }
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return Status.CANCELLED.withDescription("interrompido").asRuntimeException();
        }
        // ex.: falha a publicar no RabbitMQ durante um TriggerNow
        System.err.println("[grpc] erro: " + e);
        return Status.UNAVAILABLE.withDescription(String.valueOf(e.getMessage())).asRuntimeException();
    }
}
