package cron.scheduler;

import java.util.concurrent.CompletableFuture;

/**
 * Caminho por onde passam as alterações ao estado.
 *
 * Fase 1–2: {@link LocalLog}, aplica a operação logo.
 * Fase 3: SpreadLog, difunde a operação ao grupo com ordem total; o future só conclui quando a própria
 * operação é entregue e aplicada. É isso que permite, por exemplo, fazer o ack de "results" só depois
 * de o estado ter sido difundido (enunciado 5.3).
 *
 * Regra: submit é sempre chamado na thread de estado, e as operações são sempre aplicadas nessa thread.
 */
public interface StateLog {

    /** @return future que conclui com o resultado de {@link SchedulerState#apply} quando a operação foi aplicada */
    CompletableFuture<Boolean> submit(SchedulerState.Op op);
}
