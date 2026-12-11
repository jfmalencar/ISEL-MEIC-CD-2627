package cron.worker;

import cron.common.JobMessage;
import cron.common.ResultMessage;

/**
 * Executa um job e devolve o estado a publicar (DONE ou FAILED).
 * Fase 1: {@link DryRunExecutor} (só escreve o que faria). Fase 2: executor que lança o contentor tp2-tasks.
 */
public interface JobExecutor {

    ResultMessage execute(JobMessage job) throws InterruptedException;
}
