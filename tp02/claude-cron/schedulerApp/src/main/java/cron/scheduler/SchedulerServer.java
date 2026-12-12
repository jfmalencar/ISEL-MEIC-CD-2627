package cron.scheduler;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import cron.common.Args;
import cron.common.Topology;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Agendador.
 *
 * Uso:
 *   java -jar schedulerApp-1.0-jar-with-dependencies.jar
 *        [--name s1] [--port 9000] [--rabbit amqp://guest:guest@localhost:5672] [--reset-queues]
 *        [--mode single|spread] [--spread localhost:4803] [--group sched] [--replicas 3] [--data-root /data]
 *
 * --mode single (fases 1–2): uma só instância, sempre líder, operações aplicadas logo (LocalLog).
 * --mode spread (fase 3): réplica de um grupo Spread. As operações são difundidas e aplicadas por todas as réplicas
 *   (SpreadLog); só o líder (nome mais baixo numa vista com quórum) dispara e consome results; quem entra recebe o
 *   estado de um membro atual antes de responder a pedidos. O --name é o nome privado no Spread (máx. 10 caracteres)
 *   e tem de ser diferente em cada réplica; --replicas é o número de réplicas configuradas (quórum = maioria).
 *
 * --data-root (opcional, fase 4): pasta de dados partilhada; o RegisterTask rejeita um input_dir que não exista lá.
 *   Sem este argumento o agendador não precisa de acesso aos dados (fases 1–3 no PC).
 *
 * Threads:
 *   - thread de estado (única): ticks, alterações ao estado, vistas e mensagens do grupo, envio para o WatchExecutions;
 *   - threads do gRPC: recebem os pedidos e entregam o trabalho à thread de estado;
 *   - thread do consumidor RabbitMQ: recebe os resultados, entrega-os à thread de estado e faz o ack;
 *   - thread do Spread (fase 3): entrega mensagens e vistas à thread de estado, pela ordem de chegada.
 */
public final class SchedulerServer {

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        String name = args.get("name", "s1");
        int port = args.getInt("port", 9000);
        String rabbitUri = args.get("rabbit", "amqp://guest:guest@localhost:5672");
        String mode = args.get("mode", "single");
        if (!mode.equals("single") && !mode.equals("spread")) {
            System.err.println("--mode tem de ser single ou spread");
            System.exit(2);
        }
        boolean replicated = mode.equals("spread");
        Path dataRoot = args.has("data-root") ? Path.of(args.get("data-root", "/data")).toAbsolutePath().normalize() : null;
        if (dataRoot != null && !Files.isDirectory(dataRoot.resolve("input"))) {
            System.err.println("--data-root " + dataRoot + " não tem a pasta input/");
            System.exit(2);
        }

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
        JobPublisher publisher = new JobPublisher(rabbit.createChannel());

        StateLog log;
        Ticker ticker;
        ResultConsumer results;
        SchedulerService.Trigger trigger;
        BooleanSupplier ready;
        SpreadReplica spread = null;

        if (!replicated) {
            // fases 1–2: agendador único e sempre líder
            log = new LocalLog(state);
            ticker = new Ticker(state, log, publisher, Ticker::nowSeconds);
            results = new ResultConsumer(rabbit.createChannel(), stateThread, log);
            results.start();
            trigger = ticker::triggerNow;
            ready = () -> true;
        } else {
            // fase 3: réplica no grupo Spread
            String[] daemon = args.get("spread", "localhost:4803").split(":");
            String daemonHost = daemon[0];
            int daemonPort = daemon.length > 1 ? Integer.parseInt(daemon[1]) : 4803;
            int replicas = args.getInt("replicas", 3);

            spread = new SpreadReplica(name, args.get("group", "sched"), stateThread);
            Leadership leadership = new Leadership(name);
            ReplicaCore core = new ReplicaCore(name, state, new GroupView(name, replicas), spread, leadership);
            spread.attach(core);

            log = new SpreadLog(core);
            ticker = new Ticker(state, log, publisher, Ticker::nowSeconds);
            ticker.setEnabled(false);                       // só dispara quando for líder
            results = new ResultConsumer(rabbit.createChannel(), stateThread, log);   // só consome quando for líder
            leadership.bind(ticker, results);
            // TriggerNow: fixa o scheduledTime, difunde TRIGGER e responde já; o líder publica o job (enunciado 5.1)
            trigger = taskId -> {
                long scheduledTime = Ticker.nowSeconds();
                core.broadcastTrigger(taskId, scheduledTime);
                return SchedulerState.execIdOf(taskId, scheduledTime);
            };
            ready = core::isReady;

            spread.connect(daemonHost, daemonPort);
            spread.join();
            System.out.printf("Réplica %s no grupo %s (%d réplicas configuradas, quórum %d)%n",
                    name, args.get("group", "sched"), replicas, replicas / 2 + 1);
        }

        // disparo: um tick por segundo na thread de estado (na fase 3 só faz algo no líder)
        stateThread.scheduleAtFixedRate(ticker, 1, 1, TimeUnit.SECONDS);

        // gRPC: qualquer réplica aceita pedidos
        Server server = ServerBuilder.forPort(port)
                .addService(new SchedulerService(name, state, log, trigger, ready, stateThread, watchers, dataRoot))
                .build()
                .start();
        System.out.printf("Agendador %s (%s): gRPC no porto %d, RabbitMQ em %s%s%n",
                name, mode, port, hideSecret(rabbitUri),
                dataRoot == null ? "" : ", input_dir verificado em " + dataRoot);

        SpreadReplica spreadToClose = spread;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("A terminar...");
            watchers.closeAll();
            server.shutdown();
            if (spreadToClose != null) {
                spreadToClose.close();   // sai do grupo: as outras réplicas recebem a vista nova
            }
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
