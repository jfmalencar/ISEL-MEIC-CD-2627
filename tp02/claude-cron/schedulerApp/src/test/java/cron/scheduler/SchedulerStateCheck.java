package cron.scheduler;

import cron.scheduler.SchedulerState.Dispatched;
import cron.scheduler.SchedulerState.ExecState;
import cron.scheduler.SchedulerState.Finished;
import cron.scheduler.SchedulerState.Occurrence;
import cron.scheduler.SchedulerState.Register;
import cron.scheduler.SchedulerState.TaskDefinition;

import java.util.ArrayList;
import java.util.List;

/**
 * Verificação do SchedulerState sem bibliotecas (não precisa de JUnit nem de rede).
 *
 * Correr a partir de schedulerApp/:
 *   javac -d /tmp/check src/main/java/cron/scheduler/SchedulerState.java src/test/java/cron/scheduler/SchedulerStateCheck.java
 *   java -cp /tmp/check cron.scheduler.SchedulerStateCheck
 */
public final class SchedulerStateCheck {

    private static int failures = 0;

    public static void main(String[] args) {
        duasTarefasComIntervalosDiferentes();
        tickAtrasadoDisparaTodasAsOcorrencias();
        triggerNowNaoMexeNoK();
        dispatchedRepetidoNaoAvancaKDuasVezes();
        triggerNowNoMesmoSegundoDeUmaOcorrenciaPeriodica();
        resultadosIdempotentes();
        duasReplicasComAsMesmasOpsFicamIguais();
        registoRepetidoIgnorado();
        snapshotEInstall();

        if (failures == 0) {
            System.out.println("\nTODAS AS VERIFICAÇÕES PASSARAM");
        } else {
            System.out.println("\n" + failures + " VERIFICAÇÃO(ÕES) FALHARAM");
            System.exit(1);
        }
    }

    /** Simula o Ticker com LocalLog: dispara as ocorrências em atraso e aplica DISPATCHED logo. */
    private static List<String> tick(SchedulerState s, long now) {
        List<String> fired = new ArrayList<>();
        for (Occurrence o : s.overdue(now)) {
            s.apply(new Dispatched(o.task().id(), o.scheduledTime(), true));
            // todas as tarefas destes testes têm t0 = T0
            fired.add(o.task().id() + "(k=" + ((o.scheduledTime() - T0) / o.task().intervalSeconds()) + ")");
        }
        return fired;
    }

    private static final long T0 = 1_761_566_405L;   // 12:00:05 no exemplo (o valor exato não importa)

    // t7 archive de 30 em 30 s e t8 report de 60 em 60 s, registadas às 12:00:05
    private static void duasTarefasComIntervalosDiferentes() {
        System.out.println("== exemplo: duas tarefas com intervalos diferentes");
        SchedulerState s = new SchedulerState();
        s.apply(new Register(new TaskDefinition("t7", "archive", 30, "input/documents"), T0));
        s.apply(new Register(new TaskDefinition("t8", "report", 60, "input/sales"), T0));

        check("12:00:34 nada", tick(s, T0 + 29), List.of());
        check("12:00:35 t7 k=1", tick(s, T0 + 30), List.of("t7(k=1)"));
        check("12:01:05 t7 k=2, t8 k=1", tick(s, T0 + 60), List.of("t7(k=2)", "t8(k=1)"));
        check("12:01:35 t7 k=3", tick(s, T0 + 90), List.of("t7(k=3)"));
        // 12:01:50 TriggerNow(t8): ocorrência extra, não muda o k
        s.apply(new Dispatched("t8", T0 + 105, false));
        check("TriggerNow t8 cria execução extra", s.execution("t8-" + (T0 + 105)) != null, true);
        check("12:02:05 t7 k=4, t8 k=2", tick(s, T0 + 120), List.of("t7(k=4)", "t8(k=2)"));
        check("execId no formato taskId-scheduledTime", s.listExecutions("t7").get(0).execId(), "t7-" + (T0 + 30));
        check("t8 tem 3 execuções (2 periódicas + 1 TriggerNow)", s.listExecutions("t8").size(), 3);
    }

    private static void tickAtrasadoDisparaTodasAsOcorrencias() {
        System.out.println("== tick atrasado");
        SchedulerState s = new SchedulerState();
        s.apply(new Register(new TaskDefinition("a", "report", 10, "input/sales"), T0));
        List<Occurrence> overdue = s.overdue(T0 + 35);
        check("3 ocorrências em atraso", overdue.size(), 3);
        check("com o scheduledTime original", overdue.stream().map(Occurrence::scheduledTime).toList(),
                List.of(T0 + 10, T0 + 20, T0 + 30));
        check("overdue não altera o k", s.nextK("a"), 1L);
        tick(s, T0 + 35);
        check("depois de disparar, k = 4", s.nextK("a"), 4L);
    }

    private static void triggerNowNaoMexeNoK() {
        System.out.println("== TriggerNow");
        SchedulerState s = new SchedulerState();
        s.apply(new Register(new TaskDefinition("a", "report", 10, "input/sales"), T0));
        s.apply(new Dispatched("a", T0 + 3, false));
        check("k continua 1", s.nextK("a"), 1L);
        check("execução DISPATCHED", s.execution("a-" + (T0 + 3)).state(), ExecState.DISPATCHED);
        check("ciclo normal continua: ocorrência k=1 em t0+10", s.overdue(T0 + 10).get(0).scheduledTime(), T0 + 10);
    }

    private static void dispatchedRepetidoNaoAvancaKDuasVezes() {
        System.out.println("== DISPATCHED repetido");
        SchedulerState s = new SchedulerState();
        s.apply(new Register(new TaskDefinition("a", "report", 10, "input/sales"), T0));
        Dispatched d = new Dispatched("a", T0 + 10, true);
        check("primeira aplicação muda o estado", s.apply(d), true);
        check("segunda aplicação não muda", s.apply(d), false);
        check("k = 2 (e não 3)", s.nextK("a"), 2L);
    }

    private static void triggerNowNoMesmoSegundoDeUmaOcorrenciaPeriodica() {
        System.out.println("== TriggerNow no segundo de uma ocorrência periódica");
        SchedulerState s = new SchedulerState();
        s.apply(new Register(new TaskDefinition("a", "report", 10, "input/sales"), T0));
        s.apply(new Dispatched("a", T0 + 10, false));   // TriggerNow às t0+10
        s.apply(new Dispatched("a", T0 + 10, true));    // ocorrência periódica k=1, mesmo execId
        check("k avança na mesma (não fica preso)", s.nextK("a"), 2L);
        check("uma só execução", s.listExecutions("a").size(), 1);
    }

    private static void resultadosIdempotentes() {
        System.out.println("== resultados idempotentes");
        SchedulerState s = new SchedulerState();
        List<String> events = new ArrayList<>();
        s.setExecutionListener(e -> events.add(e.execId() + ":" + e.state()));
        s.apply(new Register(new TaskDefinition("a", "report", 10, "input/sales"), T0));
        String id = "a-" + (T0 + 10);
        s.apply(new Dispatched("a", T0 + 10, true));
        check("DONE aplicado", s.apply(new Finished(id, ExecState.DONE, "results/a/" + (T0 + 10), "")), true);
        check("DONE repetido ignorado", s.apply(new Finished(id, ExecState.DONE, "results/a/x", "")), false);
        check("FAILED depois de DONE ignorado", s.apply(new Finished(id, ExecState.FAILED, "", "erro")), false);
        check("result_path da primeira atualização", s.execution(id).resultPath(), "results/a/" + (T0 + 10));
        check("execução desconhecida ignorada", s.apply(new Finished("x-1", ExecState.DONE, "", "")), false);
        check("WatchExecutions recebe 2 eventos", events, List.of(id + ":DISPATCHED", id + ":DONE"));
        check("FAILED guarda o erro e não o result_path", failedKeepsError(), true);
    }

    private static boolean failedKeepsError() {
        SchedulerState s = new SchedulerState();
        s.apply(new Register(new TaskDefinition("a", "report", 10, "input/x"), T0));
        s.apply(new Dispatched("a", T0 + 10, true));
        s.apply(new Finished("a-" + (T0 + 10), ExecState.FAILED, "ignorado", "input inexistente"));
        var e = s.execution("a-" + (T0 + 10));
        return e.state() == ExecState.FAILED && e.error().equals("input inexistente") && e.resultPath().isEmpty();
    }

    private static void duasReplicasComAsMesmasOpsFicamIguais() {
        System.out.println("== duas réplicas, mesmas ops, mesma ordem");
        List<SchedulerState.Op> ops = List.of(
                new Register(new TaskDefinition("s1-1", "report", 5, "input/sales"), T0),
                new Register(new TaskDefinition("s2-1", "archive", 7, "input/documents"), T0 + 1),
                new Dispatched("s1-1", T0 + 5, true),
                new Dispatched("s2-1", T0 + 8, true),
                new Finished("s1-1-" + (T0 + 5), ExecState.DONE, "results/s1-1/" + (T0 + 5), ""),
                new Dispatched("s1-1", T0 + 6, false),
                new Dispatched("s1-1", T0 + 5, true),                          // repetido
                new Finished("s2-1-" + (T0 + 8), ExecState.FAILED, "", "falhou"));
        SchedulerState a = new SchedulerState();
        SchedulerState b = new SchedulerState();
        ops.forEach(a::apply);
        ops.forEach(b::apply);
        check("mesmas tarefas", a.listTasks(), b.listTasks());
        check("mesmas execuções s1-1", a.listExecutions("s1-1"), b.listExecutions("s1-1"));
        check("mesmas execuções s2-1", a.listExecutions("s2-1"), b.listExecutions("s2-1"));
        check("mesmo k", a.nextK("s1-1") + "," + a.nextK("s2-1"), b.nextK("s1-1") + "," + b.nextK("s2-1"));
    }

    private static void registoRepetidoIgnorado() {
        System.out.println("== REGISTER repetido");
        SchedulerState s = new SchedulerState();
        TaskDefinition t = new TaskDefinition("a", "report", 10, "input/sales");
        check("primeiro registo", s.apply(new Register(t, T0)), true);
        check("repetido ignorado (mantém o t0 original)", s.apply(new Register(t, T0 + 99)), false);
        check("ocorrência k=1 conta a partir do t0 original", s.overdue(T0 + 10).size(), 1);
    }

    // state transfer: snapshot e install
    private static void snapshotEInstall() {
        System.out.println("== snapshot e install (state transfer)");
        SchedulerState a = new SchedulerState();
        a.apply(new Register(new TaskDefinition("s1-1", "report", 10, "input/sales"), T0));
        a.apply(new Register(new TaskDefinition("s2-7", "archive", 30, "input/documents"), T0 + 2));
        tick(a, T0 + 25);                                                   // s1-1 k=1,2 disparadas
        a.apply(new Finished("s1-1-" + (T0 + 10), ExecState.DONE, "results/s1-1/" + (T0 + 10), ""));

        SchedulerState b = new SchedulerState();
        List<String> events = new ArrayList<>();
        b.setExecutionListener(e -> events.add(e.execId()));
        b.install(a.snapshot());
        check("snapshot da cópia igual ao original", b.snapshot(), a.snapshot());
        check("k preservado", b.nextK("s1-1"), a.nextK("s1-1"));
        check("install não gera eventos para o WatchExecutions", events, List.of());

        // as mesmas operações depois do install dão o mesmo resultado nas duas
        List<SchedulerState.Op> later = List.of(
                new Dispatched("s1-1", T0 + 30, true),
                new Finished("s1-1-" + (T0 + 20), ExecState.FAILED, "", "código 1"));
        later.forEach(a::apply);
        later.forEach(b::apply);
        check("operações depois do install mantêm as duas iguais", b.snapshot(), a.snapshot());
        check("install substitui o estado anterior", replaced(), true);
        check("maxTaskNumber(s2) = 7", a.maxTaskNumber("s2"), 7);
        check("maxTaskNumber(s3) = 0", a.maxTaskNumber("s3"), 0);
        boolean immutable;      // o snapshot não pode ser alterado por quem o recebe
        try {
            a.snapshot().tasks().clear();
            immutable = false;
        } catch (UnsupportedOperationException e) {
            immutable = true;
        }
        check("snapshot imutável", immutable, true);
    }

    private static boolean replaced() {
        SchedulerState x = new SchedulerState();
        x.apply(new Register(new TaskDefinition("old-1", "report", 5, "input/sales"), T0));
        x.install(new SchedulerState().snapshot());
        return x.listTasks().isEmpty() && !x.hasTask("old-1");
    }

    private static void check(String what, Object actual, Object expected) {
        boolean ok = expected.equals(actual);
        System.out.printf("  %s %s%s%n", ok ? "OK  " : "FALHA", what, ok ? "" : "  (esperado " + expected + ", obtido " + actual + ")");
        if (!ok) {
            failures++;
        }
    }
}
