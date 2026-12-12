package cron.worker;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.exception.NotFoundException;
import com.github.dockerjava.core.DefaultDockerClientConfig;
import com.github.dockerjava.core.DockerClientConfig;
import com.github.dockerjava.core.DockerClientImpl;
import com.github.dockerjava.httpclient5.ApacheDockerHttpClient;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import cron.common.Args;
import cron.common.TaskTypes;
import cron.common.Topology;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Worker: consome jobs e executa-os num contentor tp2-tasks (fase 2), ou só regista o que faria (--dry-run, fase 1).
 *
 * Uso:
 *   java -jar workerApp-1.0-jar-with-dependencies.jar
 *        [--name w1] [--rabbit amqp://guest:guest@localhost:5672] [--types report,archive,checksum]
 *        [--data-root /data] [--image tp2-tasks:1.0] [--duration N] [--fail] [--dry-run]
 *
 *   --data-root  pasta de dados NO ANFITRIÃO, montada em /data no contentor (/data nas VMs; no PC, ex.:
 *                C:\ISEL\1_Semestre\CD\Pratica\repo\tp02\data). Tem de conter input/ e results/.
 *   --duration N tarefa longa simulada: a imagem espera N segundos antes de executar (demonstração da reentrega)
 *   --fail       todas as tarefas deste worker falham de propósito (demonstração de FAILED)
 *   --dry-run    fase 1: não lança contentores, só escreve o comando (com --duration a servir de espera)
 *
 * Sem estado: podem correr quantos workers se quiser.
 */
public final class Worker {

    final static String data_path = "C:/ISEL/1_Semestre/CD/Pratica/repo/tp02/data";

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        String name = args.get("name", "w1");
        String rabbitUri = args.get("rabbit", "amqp://guest:guest@localhost:5672");
        boolean dryRun = args.has("dry-run");
        // --sleep era o nome da opção na fase 1; continua a ser aceite
        int duration = args.getInt("duration", args.getInt("sleep", 0));
        boolean fail = args.has("fail");
        String image = args.get("image", "tp2-tasks:1.0");
        String dataRootArg = args.get("data-root", Worker.data_path);
        Path dataRoot = Path.of(dataRootArg).toAbsolutePath().normalize();
        List<String> types = parseTypes(args.get("types", String.join(",", TaskTypes.ALL)));

        JobExecutor executor;
        DockerClient docker = null;
        if (dryRun) {
            executor = new DryRunExecutor(name, duration);
        } else {
            checkDataRoot(dataRoot, dataRootArg);
            docker = createDockerClient();
            checkImage(docker, image);
            executor = new ContainerExecutor(name, docker, dataRoot, image, duration, fail);
        }

        Connection rabbit = Topology.connect(rabbitUri, "worker-" + name);
        try (Channel admin = rabbit.createChannel()) {
            Topology.declare(admin);
        }
        JobConsumer consumer = new JobConsumer(name, rabbit.createChannel(), rabbit.createChannel(), executor);
        consumer.start(types);
        System.out.printf("Worker %s pronto: %s%s%s%n", name,
                dryRun ? "dry-run (fase 1)" : "imagem " + image + ", dados em " + dataRoot,
                duration > 0 ? ", duration=" + duration + "s" : "",
                fail ? ", --fail" : "");

        CountDownLatch done = new CountDownLatch(1);
        DockerClient dockerToClose = docker;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            // 1) parar o contentor em execução: o job é devolvido à fila e não fica um contentor órfão nesta VM
            //    (o worker que receber o job reentregue pode estar noutra VM e não o conseguiria remover)
            executor.shutdown();
            try {
                // 2) fechar a ligação: o job em curso, sem ack, volta à fila
                rabbit.close(2_000);
            } catch (Exception ignored) {
                // a ligação já pode ter caído
            }
            try {
                if (dockerToClose != null) {
                    dockerToClose.close();
                }
            } catch (Exception ignored) {
                // nada a fazer
            }
            done.countDown();
        }, "shutdown"));
        done.await();
    }

    private static List<String> parseTypes(String csv) {
        List<String> types = Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
        for (String t : types) {
            if (!TaskTypes.isValid(t)) {
                System.err.println("Tipo inválido: " + t + " (válidos: " + TaskTypes.ALL + ")");
                System.exit(2);
            }
        }
        return types;
    }

    /** A pasta de dados tem de ter input/ e results/ (estrutura de data.zip, enunciado 4.1). */
    private static void checkDataRoot(Path dataRoot, String received) {
        if (!Files.isDirectory(dataRoot.resolve("input")) || !Files.isDirectory(dataRoot.resolve("results"))) {
            System.err.println("A pasta de dados " + dataRoot + " não tem input/ e results/. Indique-a com --data-root.");
            // mostra o valor recebido: um caminho sem o ':' de "C:" deixa de ser absoluto e é resolvido a partir da pasta atual
            System.err.println("Valor usado: [" + received + "]" + (Path.of(received).isAbsolute() ? ""
                    : " (não é absoluto: foi resolvido a partir de " + Path.of("").toAbsolutePath() + ")"));
            System.exit(2);
        }
    }

    /** Cliente Docker como no TP1: usa DOCKER_HOST ou o socket/named pipe por omissão do sistema. */
    private static DockerClient createDockerClient() {
        DockerClientConfig config = DefaultDockerClientConfig.createDefaultConfigBuilder().build();
        ApacheDockerHttpClient http = new ApacheDockerHttpClient.Builder()
                .dockerHost(config.getDockerHost())
                .sslConfig(config.getSSLConfig())
                .build();
        return DockerClientImpl.getInstance(config, http);
    }

    /** A imagem tp2-tasks é construída localmente (não está num registry): falhar logo se não existir. */
    private static void checkImage(DockerClient docker, String image) {
        try {
            docker.inspectImageCmd(image).exec();
        } catch (NotFoundException e) {
            System.err.println("A imagem " + image + " não existe. Construa-a na pasta tp02/tasks com: docker build -t "
                    + image + " .");
            System.exit(2);
        } catch (RuntimeException e) {
            System.err.println("Não foi possível falar com o Docker (" + e.getMessage() + "). O Docker está a correr?");
            System.exit(2);
        }
    }
}
