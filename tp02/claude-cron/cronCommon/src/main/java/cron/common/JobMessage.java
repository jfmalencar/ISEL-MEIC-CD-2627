package cron.common;

/**
 * Job publicado pelo agendador em jobs.&lt;tipo&gt; (enunciado, 3.4). Leva só referências: os dados de
 * entrada e os resultados ficam no armazenamento partilhado, nunca na mensagem.
 * Em JSON os campos ficam em snake_case (exec_id, task_id, ...), ver {@link Json}.
 */
public record JobMessage(String execId, String taskId, String type, long scheduledTime, String inputDir) {

    /** Diretoria de resultado, relativa a /data: results/&lt;taskId&gt;/&lt;scheduledTime&gt; (enunciado 4.1). */
    public String resultDir() {
        return "results/" + taskId + "/" + scheduledTime;
    }
}
