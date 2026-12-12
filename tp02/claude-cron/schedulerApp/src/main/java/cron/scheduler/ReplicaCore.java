package cron.scheduler;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Réplica do agendador num grupo com ordem total: máquina de estados replicada (enunciado 5.4), liderança (5.2) e
 * state transfer (5.5). Lógica pura: o transporte (Spread) é injetado, para poder ser testada com um grupo simulado.
 *
 * Todos os métodos são chamados na thread de estado, pela ordem em que o grupo entrega as mensagens e as vistas.
 *
 * Regras:
 *  - as operações (REGISTER, DISPATCHED, FINISHED) são difundidas e aplicadas por TODAS as réplicas, incluindo a que
 *    as enviou, quando são entregues. Assim todas aplicam as mesmas operações pela mesma ordem e ficam iguais;
 *  - submit devolve um future que só conclui quando a própria operação é entregue e aplicada;
 *  - líder = membro com o nome mais baixo numa vista com quórum, e só se já tiver o estado;
 *  - state transfer: a réplica que entra fica à espera e guarda as operações que lhe forem entregues; cada membro
 *    antigo com estado envia-lhe o snapshot tirado no momento da vista; a nova instala o primeiro que chegar e aplica
 *    as operações guardadas. Pela sincronia virtual, as mensagens entregues depois da vista são as mesmas em todos
 *    os membros, por isso snapshot + operações guardadas = estado das outras réplicas.
 */
public final class ReplicaCore {

    /** Envio de mensagens para o grupo (implementado com o Spread). */
    public interface Transport {
        void multicast(GroupMessage message) throws Exception;

        void sendTo(String member, GroupMessage message) throws Exception;
    }

    /** O que a réplica tem de fazer quando muda de papel ou recebe um TRIGGER. Chamado na thread de estado. */
    public interface Events {
        void onLeadershipChanged(boolean leader);

        void onReady();

        void onTrigger(String taskId, long scheduledTime);
    }

    private final String name;
    private final SchedulerState state;
    private final GroupView view;
    private final Transport transport;
    private final Events events;

    private boolean ready = false;                       // já tem o estado (pode responder a pedidos)
    private boolean leader = false;
    private final List<GroupMessage> pending = new ArrayList<>();                     // ops recebidas antes do STATE
    private final Map<String, CompletableFuture<Boolean>> waiting = new HashMap<>();  // opId -> future da origem
    private long opSequence = 0;

    public ReplicaCore(String name, SchedulerState state, GroupView view, Transport transport, Events events) {
        this.name = name;
        this.state = state;
        this.view = view;
        this.transport = transport;
        this.events = events;
    }

    // ------------------------------------------------------------------ pedidos desta réplica

    /** Difunde uma operação. O future conclui quando ela for entregue e aplicada nesta réplica. */
    public CompletableFuture<Boolean> submit(SchedulerState.Op op) {
        CompletableFuture<Boolean> f = new CompletableFuture<>();
        if (!ready) {
            f.completeExceptionally(new IllegalStateException("a réplica " + name + " ainda não tem o estado"));
            return f;
        }
        String opId = name + "#" + (++opSequence);
        waiting.put(opId, f);
        try {
            transport.multicast(GroupMessage.op(name, opId, op));
        } catch (Exception e) {
            waiting.remove(opId);
            f.completeExceptionally(e);
        }
        return f;
    }

    /** TriggerNow recebido por esta réplica: difunde TRIGGER; só o líder o executa (enunciado 5.1). */
    public void broadcastTrigger(String taskId, long scheduledTime) throws Exception {
        transport.multicast(GroupMessage.trigger(name, taskId, scheduledTime));
    }

    // ------------------------------------------------------------------ entregas do grupo

    public void onMessage(GroupMessage m) {
        switch (m.kind()) {
            case OP -> {
                if (!ready) {
                    pending.add(m);      // aplicada depois de instalar o STATE
                } else {
                    applyOp(m);
                }
            }
            case TRIGGER -> {
                if (ready && leader) {
                    events.onTrigger(m.taskId(), m.scheduledTime());
                }
            }
            case STATE -> {
                if (!ready) {
                    installState(m);
                }
                // já com estado: STATE repetido (todos os membros antigos o enviam) é ignorado
            }
        }
    }

    public void onView(List<String> members) {
        GroupView.Change change = view.update(members);
        log("vista " + view + (change.joined().isEmpty() ? "" : ", entrou " + change.joined())
                + (change.left().isEmpty() ? "" : ", saiu " + change.left()));

        if (change.selfJoined()) {
            pending.clear();
            if (view.isAlone()) {
                // primeiro membro do grupo: começa com o estado vazio
                becomeReady("primeiro membro do grupo, estado vazio");
            } else {
                ready = false;
                log("à espera do estado de um membro atual");
            }
        } else if (ready) {
            // enviar o estado a quem entrou: o snapshot é o estado neste ponto da ordem total
            for (String member : change.joined()) {
                if (!member.equals(name)) {
                    try {
                        transport.sendTo(member, GroupMessage.state(name, state.snapshot()));
                        log("estado enviado a " + member);
                    } catch (Exception e) {
                        log("falha a enviar o estado a " + member + ": " + e.getMessage());
                    }
                }
            }
        } else if (view.isAlone()) {
            // todos os membros antigos saíram antes de enviar o estado: o enunciado assume que isto não acontece
            log("AVISO: nenhum membro com estado no grupo; a continuar com o estado vazio");
            for (GroupMessage m : pending) {
                state.apply(m.op());
            }
            pending.clear();
            becomeReady("sem membros com estado");
        }
        updateLeadership();
    }

    // ------------------------------------------------------------------ auxiliares

    private void applyOp(GroupMessage m) {
        boolean changed = state.apply(m.op());
        if (name.equals(m.origin()) && m.opId() != null) {
            CompletableFuture<Boolean> f = waiting.remove(m.opId());
            if (f != null) {
                f.complete(changed);
            }
        }
    }

    private void installState(GroupMessage m) {
        state.install(m.snapshot());
        int buffered = pending.size();
        for (GroupMessage op : pending) {
            applyOp(op);
        }
        pending.clear();
        becomeReady("estado recebido de " + m.origin() + " (" + m.snapshot().tasks().size() + " tarefas, "
                + m.snapshot().executions().size() + " execuções, " + buffered + " operações guardadas)");
        updateLeadership();
    }

    private void becomeReady(String why) {
        ready = true;
        log("pronta: " + why);
        events.onReady();
    }

    private void updateLeadership() {
        boolean now = ready && view.isSelfLeader();
        if (now != leader) {
            leader = now;
            log(now ? "PASSOU A LÍDER" : "deixou de ser líder");
            events.onLeadershipChanged(now);
        }
    }

    private void log(String msg) {
        System.out.println("[grupo " + name + "] " + msg);
    }

    public boolean isReady() {
        return ready;
    }

    public boolean isLeader() {
        return leader;
    }

    public GroupView view() {
        return view;
    }
}
