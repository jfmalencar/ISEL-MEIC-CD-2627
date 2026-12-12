package cron.scheduler;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Estado do agendador: tarefas registadas e histórico de execuções (enunciado 2.2 e 5.4).
 *
 * O estado só muda através de operações ({@link Op}) aplicadas com {@link #apply(Op)}. É determinístico:
 * duas réplicas que apliquem as mesmas operações pela mesma ordem ficam iguais. Na fase 1 as operações são
 * aplicadas logo (LocalLog); na fase 3 são difundidas ao grupo Spread com ordem total e aplicadas por todas
 * as réplicas, sem alterar esta classe.
 *
 * Não é thread-safe de propósito: só a thread de estado (ver SchedulerServer) lhe acede.
 * Não tem dependências externas, para poder ser testada sem o gRPC nem o RabbitMQ.
 */
public final class SchedulerState {

    // ------------------------------------------------------------------ tipos

    public record TaskDefinition(String id, String type, int intervalSeconds, String inputDir) { }

    public enum ExecState { DISPATCHED, DONE, FAILED }

    public record ExecutionRecord(String execId, String taskId, long scheduledTime, ExecState state,
                                  String resultPath, String error) { }

    /** Uma ocorrência a disparar. periodic=false nas ocorrências extra do TriggerNow. */
    public record Occurrence(TaskDefinition task, long scheduledTime, boolean periodic) {
        public String execId() {
            return execIdOf(task.id(), scheduledTime);
        }
    }

    /** Operações que alteram o estado (mensagens REGISTER, DISPATCHED, DONE/FAILED da tabela 5.4). */
    public sealed interface Op permits Register, Dispatched, Finished { }

    /** Regista uma tarefa com o t0 fixado por quem recebeu o pedido. */
    public record Register(TaskDefinition task, long t0) implements Op { }

    /** Um job foi publicado. Se for a ocorrência periódica k da tarefa, o k avança. */
    public record Dispatched(String taskId, long scheduledTime, boolean periodic) implements Op {
        public String execId() {
            return execIdOf(taskId, scheduledTime);
        }
    }

    /** Estado final de uma execução (state = DONE ou FAILED). */
    public record Finished(String execId, ExecState state, String resultPath, String error) implements Op {
        public Finished {
            if (state == ExecState.DISPATCHED) {
                throw new IllegalArgumentException("Finished só aceita DONE ou FAILED");
            }
        }
    }

    /** Uma tarefa no snapshot: definição, instante de registo e índice da próxima ocorrência periódica. */
    public record TaskSnapshot(TaskDefinition task, long t0, long nextK) { }

    /** Estado completo, para o state transfer da fase 3 (enunciado 5.4). Tarefas e execuções pela ordem interna. */
    public record Snapshot(List<TaskSnapshot> tasks, List<ExecutionRecord> executions) { }

    private static final class TaskEntry {
        final TaskDefinition def;
        final long t0;
        long nextK = 1;     // índice da próxima ocorrência periódica a disparar

        TaskEntry(TaskDefinition def, long t0) {
            this.def = def;
            this.t0 = t0;
        }

        long scheduledTime(long k) {
            return t0 + k * def.intervalSeconds();
        }
    }

    // ------------------------------------------------------------------ estado

    private final Map<String, TaskEntry> tasks = new LinkedHashMap<>();             // ordem de registo
    private final Map<String, ExecutionRecord> executions = new LinkedHashMap<>();  // ordem de disparo
    private Consumer<ExecutionRecord> executionListener = e -> { };

    public static String execIdOf(String taskId, long scheduledTime) {
        return taskId + "-" + scheduledTime;
    }

    /** Chamado (na thread de estado) sempre que uma execução muda: usado pelo WatchExecutions. */
    public void setExecutionListener(Consumer<ExecutionRecord> listener) {
        this.executionListener = listener;
    }

    /**
     * Aplica uma operação. Todas são idempotentes: aplicar a mesma operação duas vezes não muda o resultado,
     * o que é necessário porque o RabbitMQ entrega "at-least-once" (enunciado 4.2).
     *
     * @return true se o estado mudou
     */
    public boolean apply(Op op) {
        return switch (op) {
            case Register r -> applyRegister(r);
            case Dispatched d -> applyDispatched(d);
            case Finished f -> applyFinished(f);
        };
    }

    private boolean applyRegister(Register r) {
        if (tasks.containsKey(r.task().id())) {
            return false;
        }
        tasks.put(r.task().id(), new TaskEntry(r.task(), r.t0()));
        return true;
    }

    private boolean applyDispatched(Dispatched d) {
        TaskEntry t = tasks.get(d.taskId());
        if (t == null) {
            return false;
        }
        boolean changed = false;
        // o k só avança se for exatamente a próxima ocorrência periódica: um DISPATCHED repetido não o avança 2 vezes
        if (d.periodic() && d.scheduledTime() == t.scheduledTime(t.nextK)) {
            t.nextK++;
            changed = true;
        }
        // um TriggerNow pode coincidir com o segundo de uma ocorrência periódica: mesmo execId, uma só execução
        if (!executions.containsKey(d.execId())) {
            ExecutionRecord e = new ExecutionRecord(d.execId(), d.taskId(), d.scheduledTime(),
                    ExecState.DISPATCHED, "", "");
            executions.put(d.execId(), e);
            executionListener.accept(e);
            changed = true;
        }
        return changed;
    }

    private boolean applyFinished(Finished f) {
        ExecutionRecord old = executions.get(f.execId());
        if (old == null) {
            // ex.: resultado de uma execução de um arranque anterior do agendador (o estado só existe em memória)
            System.err.println("[state] resultado de execução desconhecida ignorado: " + f.execId());
            return false;
        }
        if (old.state() != ExecState.DISPATCHED) {
            return false;   // resultado repetido: a primeira atualização é a que conta
        }
        ExecutionRecord e = new ExecutionRecord(old.execId(), old.taskId(), old.scheduledTime(), f.state(),
                f.state() == ExecState.DONE ? nz(f.resultPath()) : "",
                f.state() == ExecState.FAILED ? nz(f.error()) : "");
        executions.put(e.execId(), e);
        executionListener.accept(e);
        return true;
    }

    // ------------------------------------------------------------------ state transfer

    /** Cópia do estado completo. Os records são imutáveis, por isso a cópia não partilha nada que mude. */
    public Snapshot snapshot() {
        List<TaskSnapshot> ts = new ArrayList<>();
        for (TaskEntry t : tasks.values()) {
            ts.add(new TaskSnapshot(t.def, t.t0, t.nextK));
        }
        return new Snapshot(List.copyOf(ts), List.copyOf(executions.values()));
    }

    /**
     * Substitui o estado pelo do snapshot (réplica que entra no grupo). Não avisa o listener: o WatchExecutions só
     * envia mudanças a partir do momento em que o cliente se liga, e estas execuções já tinham acontecido.
     */
    public void install(Snapshot snapshot) {
        tasks.clear();
        executions.clear();
        for (TaskSnapshot t : snapshot.tasks()) {
            TaskEntry e = new TaskEntry(t.task(), t.t0());
            e.nextK = t.nextK();
            tasks.put(t.task().id(), e);
        }
        for (ExecutionRecord e : snapshot.executions()) {
            executions.put(e.execId(), e);
        }
    }

    /**
     * Maior número já usado nos ids "replicaName-N" (0 se nenhum). Uma réplica que reinicia com o mesmo nome continua
     * a numeração a partir daqui, para não gerar um id que já existe (o REGISTER repetido seria ignorado).
     */
    public int maxTaskNumber(String replicaName) {
        String prefix = replicaName + "-";
        int max = 0;
        for (String id : tasks.keySet()) {
            if (id.startsWith(prefix)) {
                try {
                    max = Math.max(max, Integer.parseInt(id.substring(prefix.length())));
                } catch (NumberFormatException ignored) {
                    // id com outro formato: não conta
                }
            }
        }
        return max;
    }

    // ------------------------------------------------------------------ consultas

    /**
     * Ocorrências periódicas em atraso (scheduledTime ≤ now), por tarefa e por ordem de k (enunciado 2.2).
     * Não altera o estado: o k só avança quando o DISPATCHED correspondente é aplicado.
     */
    public List<Occurrence> overdue(long now) {
        List<Occurrence> result = new ArrayList<>();
        for (TaskEntry t : tasks.values()) {
            for (long k = t.nextK; t.scheduledTime(k) <= now; k++) {
                result.add(new Occurrence(t.def, t.scheduledTime(k), true));
            }
        }
        return result;
    }

    public boolean hasTask(String taskId) {
        return tasks.containsKey(taskId);
    }

    public TaskDefinition task(String taskId) {
        TaskEntry t = tasks.get(taskId);
        return t == null ? null : t.def;
    }

    /** Índice da próxima ocorrência periódica (para testes e diagnóstico). */
    public long nextK(String taskId) {
        TaskEntry t = tasks.get(taskId);
        return t == null ? -1 : t.nextK;
    }

    public List<TaskDefinition> listTasks() {
        return tasks.values().stream().map(t -> t.def).toList();
    }

    public List<ExecutionRecord> listExecutions(String taskId) {
        return executions.values().stream()
                .filter(e -> e.taskId().equals(taskId))
                .sorted(Comparator.comparingLong(ExecutionRecord::scheduledTime))
                .toList();
    }

    public ExecutionRecord execution(String execId) {
        return executions.get(execId);
    }

    private static String nz(String s) {
        return s == null ? "" : s;
    }
}
