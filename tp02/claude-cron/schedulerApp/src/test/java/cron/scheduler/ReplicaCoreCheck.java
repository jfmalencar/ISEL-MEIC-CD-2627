package cron.scheduler;

import cron.scheduler.SchedulerState.Dispatched;
import cron.scheduler.SchedulerState.ExecState;
import cron.scheduler.SchedulerState.Finished;
import cron.scheduler.SchedulerState.Register;
import cron.scheduler.SchedulerState.TaskDefinition;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Verificação do ReplicaCore com um grupo simulado (sem Spread nem bibliotecas).
 *
 * O "Bus" imita as garantias que o agendador usa do Spread: uma só fila entrega mensagens e vistas a todos os
 * membros pela mesma ordem (ordem total), e as vistas são pontos de sincronização (sincronia virtual): uma mensagem
 * difundida depois de uma vista chega a todos os membros dessa vista, incluindo quem acabou de entrar.
 *
 * Correr a partir de schedulerApp/:
 *   javac -d /tmp/check src/main/java/cron/scheduler/{SchedulerState,StateLog,GroupView,GroupMessage,ReplicaCore,SpreadLog}.java \
 *         src/test/java/cron/scheduler/ReplicaCoreCheck.java
 *   java -cp /tmp/check cron.scheduler.ReplicaCoreCheck
 */
public final class ReplicaCoreCheck {

    private static final long T0 = 1_761_566_400L;
    private static int failures = 0;

    // ------------------------------------------------------------------ grupo simulado

    static final class Node implements ReplicaCore.Events {
        final String name;
        final SchedulerState state = new SchedulerState();
        final ReplicaCore core;
        final List<String> triggers = new ArrayList<>();
        final List<Boolean> leadership = new ArrayList<>();

        Node(String name, Bus bus) {
            this.name = name;
            this.core = new ReplicaCore(name, state, new GroupView(name, 3), new ReplicaCore.Transport() {
                @Override
                public void multicast(GroupMessage m) {
                    bus.queue.add(new Event(m, null, null));
                }

                @Override
                public void sendTo(String member, GroupMessage m) {
                    bus.queue.add(new Event(m, member, null));
                }
            }, this);
        }

        @Override
        public void onLeadershipChanged(boolean leader) {
            leadership.add(leader);
        }

        @Override
        public void onReady() { }

        @Override
        public void onTrigger(String taskId, long scheduledTime) {
            triggers.add(taskId + "@" + scheduledTime);
        }
    }

    /** message != null: entrega (target == null → a todos os membros); members != null: nova vista. */
    record Event(GroupMessage message, String target, List<String> members) { }

    static final class Bus {
        final Deque<Event> queue = new ArrayDeque<>();
        final Map<String, Node> members = new LinkedHashMap<>();

        void join(Node n) {
            members.put(n.name, n);
            queue.add(new Event(null, null, List.copyOf(members.keySet())));
        }

        void leave(Node n) {
            members.remove(n.name);
            queue.add(new Event(null, null, List.copyOf(members.keySet())));
        }

        /** Entrega tudo o que está na fila, por ordem. As entregas podem gerar novas mensagens (ex.: STATE). */
        void run() {
            while (!queue.isEmpty()) {
                Event e = queue.poll();
                if (e.members() != null) {
                    for (String m : e.members()) {
                        Node n = members.get(m);
                        if (n != null) {
                            n.core.onView(e.members());
                        }
                    }
                } else if (e.target() != null) {
                    Node n = members.get(e.target());
                    if (n != null) {
                        n.core.onMessage(e.message());
                    }
                } else {
                    for (Node n : List.copyOf(members.values())) {
                        n.core.onMessage(e.message());
                    }
                }
            }
        }
    }

    // ------------------------------------------------------------------ cenários

    public static void main(String[] args) throws Exception {
        Bus bus = new Bus();
        Node s1 = new Node("s1", bus);
        Node s2 = new Node("s2", bus);
        Node s3 = new Node("s3", bus);

        System.out.println("== arranque: s1 sozinho, depois s2");
        bus.join(s1);
        bus.run();
        check("s1 pronto com estado vazio", s1.core.isReady(), true);
        check("s1 sozinho não é líder (sem quórum 2/3)", s1.core.isLeader(), false);
        check("submit numa réplica sem estado falha", s2.core.submit(reg("x", T0)).isCompletedExceptionally(), true);
        bus.join(s2);
        bus.run();
        check("s2 recebeu o estado e está pronto", s2.core.isReady(), true);
        check("com 2/3 há quórum: líder s1", s1.core.isLeader() + "," + s2.core.isLeader(), "true,false");

        System.out.println("== RegisterTask em réplicas diferentes");
        CompletableFuture<Boolean> f1 = s1.core.submit(reg("s1-1", T0));
        CompletableFuture<Boolean> f2 = s2.core.submit(reg("s2-1", T0 + 1));
        check("o future não conclui antes da entrega", f1.isDone(), false);
        bus.run();
        check("future da origem conclui depois da entrega", f1.isDone() && f2.isDone(), true);
        check("as duas réplicas têm as duas tarefas", ids(s1) + "|" + ids(s2), "[s1-1, s2-1]|[s1-1, s2-1]");

        System.out.println("== s3 entra com operações antes e depois da vista");
        s1.core.submit(new Dispatched("s1-1", T0 + 10, true));                 // antes da vista
        bus.join(s3);
        s1.core.submit(new Dispatched("s1-1", T0 + 20, true));                 // depois da vista, antes do STATE
        s1.core.submit(new Finished("s1-1-" + (T0 + 10), ExecState.DONE, "results/s1-1/" + (T0 + 10), ""));
        bus.run();
        check("s3 pronto", s3.core.isReady(), true);
        check("s3 igual a s1 (snapshot + ops guardadas)", s3.state.snapshot(), s1.state.snapshot());
        check("s2 igual a s1", s2.state.snapshot(), s1.state.snapshot());
        check("k avançou 2 vezes em todas", s1.state.nextK("s1-1") + "," + s3.state.nextK("s1-1"), "3,3");
        check("líder continua s1", leaders(s1, s2, s3), "s1");

        System.out.println("== TriggerNow recebido por s3");
        s3.core.broadcastTrigger("s2-1", T0 + 33);
        bus.run();
        check("só o líder executa o TRIGGER", s1.triggers + "|" + s2.triggers + "|" + s3.triggers,
                "[s2-1@" + (T0 + 33) + "]|[]|[]");

        System.out.println("== o líder s1 falha");
        bus.leave(s1);
        bus.run();
        check("novo líder: s2 (nome mais baixo)", leaders(s2, s3), "s2");
        check("s2 recebeu o aviso de liderança", s2.leadership, List.of(true));
        Node newLeader = s2;
        newLeader.core.submit(new Dispatched("s1-1", T0 + 30, true));        // novo líder retoma o disparo
        bus.run();
        check("o novo líder continua o k a partir do estado replicado", s3.state.nextK("s1-1"), 4L);

        System.out.println("== s2 também falha: s3 sozinho");
        bus.leave(s2);
        bus.run();
        check("sem quórum, ninguém é líder", s3.core.isLeader(), false);
        check("s3 continua com o estado", s3.state.listTasks().size(), 2);

        System.out.println("== s1 volta a entrar com o mesmo nome");
        Node s1b = new Node("s1", bus);
        bus.join(s1b);
        bus.run();
        check("s1 recebeu o estado de s3", s1b.state.snapshot(), s3.state.snapshot());
        check("com 2/3, s1 (nome mais baixo) volta a ser líder", leaders(s1b, s3), "s1");
        check("numeração dos ids de s1 continua (próximo s1-2)", s1b.state.maxTaskNumber("s1") + 1, 2);

        System.out.println("== STATE repetido é ignorado");
        Node s2b = new Node("s2", bus);
        bus.join(s2b);
        bus.run();      // s1b e s3 enviam ambos o estado
        check("s2 instalou um só estado e ficou igual", s2b.state.snapshot(), s1b.state.snapshot());

        if (failures == 0) {
            System.out.println("\nTODAS AS VERIFICAÇÕES PASSARAM");
        } else {
            System.out.println("\n" + failures + " VERIFICAÇÃO(ÕES) FALHARAM");
            System.exit(1);
        }
    }

    private static Register reg(String id, long t0) {
        return new Register(new TaskDefinition(id, "report", 10, "input/sales"), t0);
    }

    private static List<String> ids(Node n) {
        return n.state.listTasks().stream().map(TaskDefinition::id).toList();
    }

    private static String leaders(Node... nodes) {
        List<String> l = new ArrayList<>();
        for (Node n : nodes) {
            if (n.core.isLeader()) {
                l.add(n.name);
            }
        }
        return String.join(",", l);
    }

    private static void check(String what, Object actual, Object expected) {
        boolean ok = expected.equals(actual);
        System.out.printf("  %s %s%s%n", ok ? "OK  " : "FALHA", what, ok ? "" : "  (esperado " + expected + ", obtido " + actual + ")");
        if (!ok) {
            failures++;
        }
    }
}
