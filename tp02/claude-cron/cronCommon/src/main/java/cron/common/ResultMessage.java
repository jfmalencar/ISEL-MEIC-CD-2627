package cron.common;

/**
 * Estado de uma execução, publicado pelo worker no exchange results (enunciado, 3.4).
 * state é DONE ou FAILED; result_path só em DONE; error só em FAILED.
 */
public record ResultMessage(String execId, String taskId, String state, String worker,
                            String resultPath, String error) {

    public static final String DONE = "DONE";
    public static final String FAILED = "FAILED";

    public static ResultMessage done(JobMessage job, String worker, String resultPath) {
        return new ResultMessage(job.execId(), job.taskId(), DONE, worker, resultPath, "");
    }

    public static ResultMessage failed(JobMessage job, String worker, String error) {
        return new ResultMessage(job.execId(), job.taskId(), FAILED, worker, "", error);
    }
}
