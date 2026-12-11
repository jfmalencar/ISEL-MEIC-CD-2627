package cron.scheduler;

import java.util.concurrent.CompletableFuture;

/** Fases 1 e 2: um só agendador, as operações são aplicadas de imediato. */
public final class LocalLog implements StateLog {

    private final SchedulerState state;

    public LocalLog(SchedulerState state) {
        this.state = state;
    }

    @Override
    public CompletableFuture<Boolean> submit(SchedulerState.Op op) {
        return CompletableFuture.completedFuture(state.apply(op));
    }
}
