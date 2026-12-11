package cron.worker;

import com.rabbitmq.client.Connection;
import cron.common.Args;
import cron.common.TaskTypes;
import cron.common.Topology;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Worker (fase 1: não executa tarefas, só regista o que faria).
 *
 * Uso:
 *   java -jar workerApp-1.0-jar-with-dependencies.jar
 *        [--name w1] [--rabbit amqp://guest:guest@localhost:5672]
 *        [--types report,archive,checksum] [--sleep N]
 *
 * --sleep N simula um job longo (N segundos), para a demonstração da reentrega (enunciado 3.5).
 * Sem estado: podem correr quantos workers se quiser.
 */
public final class Worker {

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        String name = args.get("name", "w1");
        String rabbitUri = args.get("rabbit", "amqp://guest:guest@localhost:5672");
        int sleepSeconds = args.getInt("sleep", 0);
        List<String> types = Arrays.stream(args.get("types", String.join(",", TaskTypes.ALL)).split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
        for (String t : types) {
            if (!TaskTypes.isValid(t)) {
                System.err.println("Tipo inválido: " + t + " (válidos: " + TaskTypes.ALL + ")");
                System.exit(2);
            }
        }

        Connection rabbit = Topology.connect(rabbitUri, "worker-" + name);
        var admin = rabbit.createChannel();
        Topology.declare(admin);
        admin.close();

        JobExecutor executor = new DryRunExecutor(name, sleepSeconds);
        JobConsumer consumer = new JobConsumer(name, rabbit.createChannel(), rabbit.createChannel(), executor);
        consumer.start(types);
        System.out.printf("Worker %s pronto (fase 1: dry-run, sleep=%ds)%n", name, sleepSeconds);

        CountDownLatch done = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                rabbit.close(2_000);   // o job em curso, sem ack, volta à fila
            } catch (Exception ignored) {
                // a ligação já pode ter caído
            }
            done.countDown();
        }, "shutdown"));
        done.await();
    }
}
