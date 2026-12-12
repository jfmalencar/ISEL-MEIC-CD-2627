package cron.scheduler;

import cron.common.JobMessage;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashSet;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Ciclo de disparo (enunciado 2.2), adaptado do SchedulerMock: corre de segundo a segundo na thread de estado.
 *
 * Por cada ocorrência: 1) publica o job e espera a confirmação do broker; 2) só depois submete DISPATCHED.
 * Esta ordem é a da fase 3 (5.3): se o agendador falhar entre os dois passos, a ocorrência volta a ser
 * disparada com o mesmo execId (execução repetida, aceitável); na ordem inversa perdia-se.
 *
 * inFlight: execIds já publicados cujo DISPATCHED ainda não foi aplicado. Na fase 1 é sempre vazio entre ticks
 * (o LocalLog aplica logo); na fase 3 evita que o tick seguinte publique outra vez a mesma ocorrência enquanto o
 * DISPATCHED anda no grupo Spread.
 */
public final class Ticker implements Runnable {

    private static final DateTimeFormatter HMS =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    private final SchedulerState state;
    private final StateLog log;
    private final JobPublisher publisher;
    private final LongSupplier clock;
    private final Set<String> inFlight = new HashSet<>();
    private volatile boolean enabled = true;   // na fase 3 só o líder dispara

    public Ticker(SchedulerState state, StateLog log, JobPublisher publisher, LongSupplier clock) {
        this.state = state;
        this.log = log;
        this.publisher = publisher;
        this.clock = clock;
    }

    public static long nowSeconds() {
        return System.currentTimeMillis() / 1000;
    }

    /**
     * Liga ou desliga o disparo (fase 3: só o líder dispara). Chamado na thread de estado.
     * Ao desligar esquece o inFlight: se voltar a ser líder, parte só do estado replicado.
     */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
        if (!enabled) {
            inFlight.clear();
        }
    }

    /** Um tick. Corre na thread de estado. */
    @Override
    public void run() {
        if (!enabled) {
            return;
        }
        // uma exceção não apanhada cancelaria todos os ticks seguintes (scheduleAtFixedRate)
        try {
            long now = clock.getAsLong();
            Set<String> blockedTasks = new HashSet<>();
            for (SchedulerState.Occurrence o : state.overdue(now)) {
                String taskId = o.task().id();
                if (blockedTasks.contains(taskId) || inFlight.contains(o.execId())) {
                    continue;
                }
                try {
                    fire(o, now);
                } catch (Exception e) {
                    // não dispara as ocorrências seguintes desta tarefa: ficam todas para o próximo tick, por ordem
                    blockedTasks.add(taskId);
                    System.err.println("[ticker] falha a publicar " + o.execId() + ": " + e.getMessage());
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * TriggerNow (enunciado 2.2): ocorrência extra com scheduledTime = agora; o k não muda.
     * Corre na thread de estado.
     *
     * @return o execId da ocorrência criada
     */
    public String triggerNow(String taskId) throws Exception {
        SchedulerState.TaskDefinition task = state.task(taskId);
        if (task == null) {
            throw new IllegalArgumentException("tarefa inexistente: " + taskId);
        }
        long now = clock.getAsLong();
        SchedulerState.Occurrence o = new SchedulerState.Occurrence(task, now, false);
        fire(o, now);
        return o.execId();
    }

    /**
     * Fase 3: o líder recebeu um TRIGGER difundido por uma réplica (que já fixou o scheduledTime e respondeu ao
     * cliente). Publica o job e difunde DISPATCHED, sem mexer no k. Corre na thread de estado.
     * Se falhar, o TriggerNow perde-se (aceite no enunciado, 5.1).
     */
    public void fireTrigger(String taskId, long scheduledTime) {
        SchedulerState.TaskDefinition task = state.task(taskId);
        if (task == null || !enabled) {
            return;
        }
        try {
            fire(new SchedulerState.Occurrence(task, scheduledTime, false), clock.getAsLong());
        } catch (Exception e) {
            System.err.println("[ticker] TriggerNow perdido (" + taskId + "): " + e.getMessage());
        }
    }

    private void fire(SchedulerState.Occurrence o, long now) throws Exception {
        SchedulerState.TaskDefinition t = o.task();
        String execId = o.execId();
        JobMessage job = new JobMessage(execId, t.id(), t.type(), o.scheduledTime(), t.inputDir());

        publisher.publish(job);                                   // 1) publicar e esperar a confirmação
        inFlight.add(execId);
        log.submit(new SchedulerState.Dispatched(t.id(), o.scheduledTime(), o.periodic()))   // 2) DISPATCHED
                .whenComplete((r, e) -> inFlight.remove(execId));

        System.out.printf("%s  publish jobs.%-8s execId=%-22s scheduled=%s atraso=%ds%s%n",
                HMS.format(Instant.ofEpochSecond(now)), t.type(), execId,
                HMS.format(Instant.ofEpochSecond(o.scheduledTime())), now - o.scheduledTime(),
                o.periodic() ? "" : "  (TriggerNow)");
    }
}
