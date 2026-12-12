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

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Implementação do contrato gRPC (enunciado 3.2).
 * O RegisterTask valida o tipo, o intervalo e o input_dir (só input/..., ver InputDirs).
 *
 * Os handlers correm nas threads do gRPC, mas tudo o que lê ou altera o estado é executado na thread de estado
 * (onState), tal como os ticks. Assim não há corridas entre pedidos, ticks e resultados.
 * Os erros são enviados com Status (CD-04.2 p19): um Throwable simples chegaria ao cliente como UNKNOWN.
 */
public final class SchedulerService extends SchedulerGrpc.SchedulerImplBase {

    private static final long STATE_TIMEOUT_S = 30;

    private final String replicaName;
    private final SchedulerState state;
    private final StateLog log;
    private final Ticker ticker;
    private final ExecutorService stateThread;
    private final ExecutionWatchers watchers;
    // id = nome da réplica + contador local: único sem coordenação, mesmo com várias réplicas (enunciado 5.1)
    private final AtomicInteger nextTaskNumber = new AtomicInteger(1);

    public SchedulerService(String replicaName, SchedulerState state, StateLog log, Ticker ticker,
                            ExecutorService stateThread, ExecutionWatchers watchers) {
        this.replicaName = replicaName;
        this.state = state;
        this.log = log;
        this.ticker = ticker;
        this.stateThread = stateThread;
        this.watchers = watchers;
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
            String id = replicaName + "-" + nextTaskNumber.getAndIncrement();
            SchedulerState.TaskDefinition def = new SchedulerState.TaskDefinition(
                    id, req.getType(), req.getIntervalSeconds(), InputDirs.normalize(req.getInputDir()));
            long t0 = Ticker.nowSeconds();   // t0 fixado uma única vez, por quem recebe o pedido
            onState(() -> log.submit(new SchedulerState.Register(def, t0)))
                    .get(STATE_TIMEOUT_S, TimeUnit.SECONDS);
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
                return ticker.triggerNow(req.getId());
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
        // o stream fica aberto: não se chama onCompleted aqui
        watchers.add((ServerCallStreamObserver<Execution>) obs);
    }

    // ------------------------------------------------------------------ auxiliares

    /** Executa na thread de estado e espera pelo resultado. */
    private <T> T onState(Callable<T> work) throws Exception {
        try {
            return stateThread.submit(work).get(STATE_TIMEOUT_S, TimeUnit.SECONDS);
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
