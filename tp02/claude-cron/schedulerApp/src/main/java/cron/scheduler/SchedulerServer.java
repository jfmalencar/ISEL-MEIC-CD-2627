package cron.scheduler;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import cron.common.Args;
import cron.common.Topology;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Agendador (fase 1: instância única, estado só em memória).
 *
 * Uso:
 *   java -jar schedulerApp-1.0-jar-with-dependencies.jar
 *        [--name s1] [--port 9000] [--rabbit amqp://guest:guest@localhost:5672] [--reset-queues]
 *
 * Threads:
 *   - thread de estado (única): ticks, alterações ao estado e envio para o WatchExecutions;
 *   - threads do gRPC: recebem os pedidos e entregam o trabalho à thread de estado;
 *   - thread do consumidor RabbitMQ: recebe os resultados, entrega-os à thread de estado e faz o ack.
 */
public final class SchedulerServer {

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        String name = args.get("name", "s1");
        int port = args.getInt("port", 9000);
        String rabbitUri = args.get("rabbit", "amqp://guest:guest@localhost:5672");

        // RabbitMQ: topologia (idempotente) e, se pedido, filas vazias
        Connection rabbit = Topology.connect(rabbitUri, "scheduler-" + name);
        try (Channel admin = rabbit.createChannel()) {
            Topology.declare(admin);
            if (args.has("reset-queues")) {
                Topology.purge(admin);
                System.out.println("Filas esvaziadas (--reset-queues).");
            }
        }

        // estado e thread de estado
        SchedulerState state = new SchedulerState();
        ScheduledExecutorService stateThread = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "state");
            t.setDaemon(true);
            return t;
        });
        ExecutionWatchers watchers = new ExecutionWatchers();
        state.setExecutionListener(watchers::notify);
        StateLog log = new LocalLog(state);

        // disparo: um tick por segundo na thread de estado
        JobPublisher publisher = new JobPublisher(rabbit.createChannel());
        Ticker ticker = new Ticker(state, log, publisher, Ticker::nowSeconds);
        stateThread.scheduleAtFixedRate(ticker, 1, 1, TimeUnit.SECONDS);

        // resultados: fase 1, agendador único e sempre "líder"
        ResultConsumer results = new ResultConsumer(rabbit.createChannel(), stateThread, log);
        results.start();

        // gRPC
        Server server = ServerBuilder.forPort(port)
                .addService(new SchedulerService(name, state, log, ticker, stateThread, watchers))
                .build()
                .start();
        System.out.printf("Agendador %s: gRPC no porto %d, RabbitMQ em %s%n", name, port, hideSecret(rabbitUri));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("A terminar...");
            watchers.closeAll();
            server.shutdown();
            stateThread.shutdownNow();
            try {
                rabbit.close(2_000);   // as mensagens de results sem ack voltam à fila
            } catch (Exception ignored) {
                // a ligação já pode ter caído
            }
        }, "shutdown"));

        server.awaitTermination();
    }

    /** Não escreve a palavra-passe do URI no ecrã. */
    static String hideSecret(String uri) {
        return uri.replaceAll("//([^:/@]+):[^@]*@", "//$1:***@");
    }
}
