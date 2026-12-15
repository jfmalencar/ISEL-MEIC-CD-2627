package cron.scheduler;

import java.util.concurrent.CompletableFuture;

/**
 * Modo spread: as operações são difundidas ao grupo de agendadores (com ordem total) e aplicadas por todas as réplicas
 * quando são entregues. O future só conclui quando a própria operação é entregue e aplicada nesta réplica.
 */
public final class SpreadLog implements StateLog {

    private final ReplicaCore replica;

    public SpreadLog(ReplicaCore replica) {
        this.replica = replica;
    }

    @Override
    public CompletableFuture<Boolean> submit(SchedulerState.Op op) {
        return replica.submit(op);
    }
}
