package cron.worker;

import cron.common.JobMessage;
import cron.common.ResultMessage;

/**
 * Modo --dry-run (fase 1, enunciado 3.1): o worker não executa nada, só escreve o comando que executaria e espera
 * --duration segundos para simular um job longo (útil para a demonstração da reentrega).
 * Publica DONE com result_path vazio, como no exemplo da secção 3.4.
 */
public final class DryRunExecutor implements JobExecutor {

    private final String workerName;
    private final int sleepSeconds;

    public DryRunExecutor(String workerName, int sleepSeconds) {
        this.workerName = workerName;
        this.sleepSeconds = sleepSeconds;
    }

    @Override
    public ResultMessage execute(JobMessage job) throws InterruptedException {
        System.out.printf("[%s]   executaria: docker run --rm --name job-%s -v /data:/data tp2-tasks:1.0 %s --input %s --output %s%n",
                workerName, job.execId(), job.type(), job.inputDir(), job.resultDir());
        if (sleepSeconds > 0) {
            System.out.printf("[%s]   a simular um job longo: %d s%n", workerName, sleepSeconds);
            Thread.sleep(sleepSeconds * 1000L);
        }
        return ResultMessage.done(job, workerName, "");
    }
}
