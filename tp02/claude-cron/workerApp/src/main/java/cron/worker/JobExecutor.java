package cron.worker;

import cron.common.JobMessage;
import cron.common.ResultMessage;

/**
 * Executa um job e devolve o estado a publicar (DONE ou FAILED).
 * {@link ContainerExecutor}: lança o contentor tp2-tasks (fase 2). {@link DryRunExecutor}: só escreve o que faria (--dry-run, fase 1).
 */
public interface JobExecutor {

    ResultMessage execute(JobMessage job) throws InterruptedException;

    /**
     * O worker está a terminar (shutdown hook): parar o que estiver a executar. O job em curso não deve ser reportado
     * como FAILED: volta à fila para outro worker. Por omissão não faz nada.
     */
    default void shutdown() { }
}
