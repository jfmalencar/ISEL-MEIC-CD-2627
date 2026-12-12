package cron.worker;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.command.WaitContainerResultCallback;
import com.github.dockerjava.api.exception.NotFoundException;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Frame;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.StreamType;
import com.github.dockerjava.api.model.Volume;
import cron.common.InputDirs;
import cron.common.JobMessage;
import cron.common.ResultMessage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Fase 2 (enunciado 4.2): executa o job num contentor da imagem tp2-tasks, com a biblioteca docker-java
 * (como no TP1). Equivale a:
 *
 *   mkdir -p &lt;dataRoot&gt;/results/&lt;taskId&gt;/&lt;scheduledTime&gt;
 *   docker rm -f job-&lt;execId&gt;
 *   docker run --name job-&lt;execId&gt; -v &lt;dataRoot&gt;:/data tp2-tasks:1.0 &lt;tipo&gt; --input &lt;input_dir&gt;
 *              --output results/&lt;taskId&gt;/&lt;scheduledTime&gt; [--duration N] [--fail]
 *
 * Estado pelo código de saída (README da imagem): 0 → DONE com o result_path; outro (1 falha, 2 argumentos ou
 * --output inexistente, 143 SIGTERM) → FAILED com o stderr. Uma tarefa que falha não é repetida.
 *
 * Erros de infraestrutura (Docker inacessível, não conseguir criar a diretoria) não são falhas da tarefa:
 * lançam RuntimeException e o JobConsumer repõe o job na fila para outro worker.
 */
public final class ContainerExecutor implements JobExecutor {

    private static final int MAX_ERROR_CHARS = 1_000;
    private static final long LOGS_TIMEOUT_S = 10;

    private final String workerName;
    private final DockerClient docker;
    private final Path dataRoot;        // pasta de dados no anfitrião: /data nas VMs, ex.: C:\...\tp02\data no PC
    private final String image;
    private final int durationSeconds;  // --duration da imagem: simula uma tarefa longa (demonstrações)
    private final boolean fail;         // --fail da imagem: a tarefa falha de propósito (demonstrações)
    private volatile String runningContainer;   // contentor em execução (para o shutdown o parar)
    private volatile boolean shuttingDown;

    public ContainerExecutor(String workerName, DockerClient docker, Path dataRoot, String image,
                             int durationSeconds, boolean fail) {
        this.workerName = workerName;
        this.docker = docker;
        this.dataRoot = dataRoot.toAbsolutePath().normalize();
        this.image = image;
        this.durationSeconds = durationSeconds;
        this.fail = fail;
    }

    @Override
    public ResultMessage execute(JobMessage job) throws InterruptedException {
        // input_dir inválido é erro da tarefa, não da infraestrutura: FAILED sem lançar o contentor
        String inputProblem = InputDirs.problem(job.inputDir());
        if (inputProblem != null) {
            return ResultMessage.failed(job, workerName, inputProblem);
        }

        // 1) diretoria de resultado: depende só do execId, por isso uma reentrega reescreve a mesma diretoria
        String resultDir = job.resultDir();
        try {
            Files.createDirectories(dataRoot.resolve(resultDir));
        } catch (IOException e) {
            throw new UncheckedIOException("não foi possível criar " + dataRoot.resolve(resultDir), e);
        }

        // 2) um worker que morreu a meio deixa o contentor a correr: removê-lo, senão o nome está ocupado
        //    e ficariam dois contentores a escrever na mesma diretoria
        String name = "job-" + job.execId();
        removeIfExists(name, true);

        // 3) lançar o contentor
        List<String> cmd = new ArrayList<>(List.of(job.type(),
                "--input", InputDirs.normalize(job.inputDir()),
                "--output", resultDir));
        if (durationSeconds > 0) {
            cmd.addAll(List.of("--duration", String.valueOf(durationSeconds)));
        }
        if (fail) {
            cmd.add("--fail");
        }
        HostConfig hostConfig = HostConfig.newHostConfig()
                .withBinds(new Bind(dataRoot.toString(), new Volume("/data")));
        if (shuttingDown) {
            throw new IllegalStateException("worker a terminar");
        }
        String containerId = docker.createContainerCmd(image)
                .withName(name)
                .withHostConfig(hostConfig)
                .withCmd(cmd)
                .exec()
                .getId();
        System.out.printf("[%s]   contentor %s: %s %s%n", workerName, name, image, String.join(" ", cmd));

        runningContainer = containerId;
        try {
            if (shuttingDown) {
                // o shutdown chegou entre a criação e o registo do contentor: não o arrancar (o finally remove-o)
                throw new IllegalStateException("worker a terminar: job " + job.execId() + " devolvido à fila");
            }
            docker.startContainerCmd(containerId).exec();
            int exitCode = docker.waitContainerCmd(containerId)
                    .exec(new WaitContainerResultCallback())
                    .awaitStatusCode();
            if (shuttingDown) {
                // o contentor foi parado porque o worker está a terminar: não é uma falha da tarefa.
                // A exceção faz o JobConsumer devolver o job à fila (sem publicar FAILED).
                throw new IllegalStateException("worker a terminar: job " + job.execId() + " devolvido à fila");
            }
            Output out = readOutput(containerId);

            // 4) estado pelo código de saída
            if (exitCode == 0) {
                System.out.printf("[%s]   código 0, resultado em %s %s%n", workerName, resultDir, out.stdout);
                return ResultMessage.done(job, workerName, resultDir);
            }
            String error = "código " + exitCode + ": " + (out.stderr.isEmpty() ? "(sem mensagem)" : out.stderr);
            System.out.printf("[%s]   %s%n", workerName, error);
            return ResultMessage.failed(job, workerName, truncate(error));
        } finally {
            runningContainer = null;
            // o contentor é sempre removido, mesmo em erro (lição do TP1)
            try {
                removeIfExists(containerId, false);
            } catch (RuntimeException e) {
                System.err.printf("[%s]   não foi possível remover %s: %s%n", workerName, name, e.getMessage());
            }
        }
    }

    /**
     * Fase 4: chamado pelo shutdown hook do worker (Ctrl+C, Stop no IntelliJ, SIGTERM). Para e remove o contentor em
     * execução. Sem isto, o contentor continuava a correr nesta VM enquanto o job reentregue era executado noutra:
     * o "docker rm -f job-&lt;execId&gt;" do outro worker só chega aos contentores da VM dele.
     * Com kill -9 o shutdown hook não corre, e o contentor fica a correr até terminar (limitação conhecida).
     */
    @Override
    public void shutdown() {
        shuttingDown = true;
        String id = runningContainer;
        if (id != null) {
            try {
                docker.removeContainerCmd(id).withForce(true).exec();
                System.out.printf("[%s] contentor em execução parado (o job volta à fila)%n", workerName);
            } catch (RuntimeException e) {
                System.err.printf("[%s] não foi possível parar o contentor: %s%n", workerName, e.getMessage());
            }
        }
    }

    /** Remove o contentor (pelo nome ou id), se existir. */
    private void removeIfExists(String nameOrId, boolean report) {
        try {
            docker.removeContainerCmd(nameOrId).withForce(true).exec();
            if (report) {
                System.out.printf("[%s]   removido contentor anterior %s (job reentregue)%n", workerName, nameOrId);
            }
        } catch (NotFoundException ignored) {
            // não existia: caso normal
        }
    }

    private record Output(String stdout, String stderr) { }

    /** Lê o stdout e o stderr do contentor terminado (o stdout da imagem é o resumo JSON). */
    private Output readOutput(String containerId) throws InterruptedException {
        StringBuilder stdout = new StringBuilder();
        StringBuilder stderr = new StringBuilder();
        docker.logContainerCmd(containerId)
                .withStdOut(true)
                .withStdErr(true)
                .exec(new ResultCallback.Adapter<Frame>() {
                    @Override
                    public void onNext(Frame frame) {
                        String text = new String(frame.getPayload(), StandardCharsets.UTF_8);
                        (frame.getStreamType() == StreamType.STDERR ? stderr : stdout).append(text);
                    }
                })
                .awaitCompletion(LOGS_TIMEOUT_S, TimeUnit.SECONDS);
        return new Output(stdout.toString().trim(), stderr.toString().trim());
    }

    private static String truncate(String s) {
        return s.length() <= MAX_ERROR_CHARS ? s : s.substring(0, MAX_ERROR_CHARS) + "…";
    }
}
