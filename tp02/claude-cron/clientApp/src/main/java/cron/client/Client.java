package cron.client;

import cron.grpc.Empty;
import cron.grpc.ExecId;
import cron.grpc.Execution;
import cron.grpc.SchedulerGrpc;
import cron.grpc.TaskDef;
import cron.grpc.TaskId;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import java.util.Scanner;

/**
 * Cliente do agendador (menu de consola).
 *
 * Uso: java -jar clientApp-1.0-jar-with-dependencies.jar [host] [porto]     (por omissão localhost 9000)
 * Pode ligar-se a qualquer réplica do agendador: basta indicar o respetivo host e porto.
 */
public final class Client {

    private static final DateTimeFormatter HMS =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    public static void main(String[] args) throws InterruptedException {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9000;

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        SchedulerGrpc.SchedulerBlockingStub blocking = SchedulerGrpc.newBlockingStub(channel);
        SchedulerGrpc.SchedulerStub async = SchedulerGrpc.newStub(channel);
        Scanner in = new Scanner(System.in);
        System.out.printf("Ligado ao agendador em %s:%d%n", host, port);

        boolean end = false;
        while (!end) {
            try {
                switch (menu(in)) {
                    case 1 -> registerTask(blocking, in);
                    case 2 -> triggerNow(blocking, in);
                    case 3 -> listTasks(blocking);
                    case 4 -> listExecutions(blocking, in);
                    case 5 -> watchExecutions(async, in);
                    case 99 -> end = true;
                    default -> System.out.println("Opção inválida.");
                }
            } catch (StatusRuntimeException e) {
                // erro enviado pelo agendador (Status) ou agendador inacessível (UNAVAILABLE)
                System.out.println("Erro: " + e.getStatus().getCode() + " - " + e.getStatus().getDescription());
            }
        }
        channel.shutdownNow();
    }

    private static void registerTask(SchedulerGrpc.SchedulerBlockingStub stub, Scanner in) {
        String type = read(in, "Tipo (report, archive, checksum)? ");
        int interval = readInt(in, "Intervalo em segundos? ");
        String inputDir = read(in, "Diretoria de entrada, relativa a /data (input/sales para report, input/documents para archive e checksum)? ");
        TaskId id = stub.registerTask(TaskDef.newBuilder()
                .setType(type).setIntervalSeconds(interval).setInputDir(inputDir).build());
        System.out.println("Tarefa registada: " + id.getId());
    }

    private static void triggerNow(SchedulerGrpc.SchedulerBlockingStub stub, Scanner in) {
        String taskId = read(in, "Id da tarefa? ");
        ExecId execId = stub.triggerNow(TaskId.newBuilder().setId(taskId).build());
        System.out.println("Execução criada: " + execId.getId());
    }

    private static void listTasks(SchedulerGrpc.SchedulerBlockingStub stub) {
        Iterator<TaskDef> it = stub.listTasks(Empty.getDefaultInstance());
        int n = 0;
        while (it.hasNext()) {
            TaskDef t = it.next();
            System.out.printf("  %-10s %-9s de %4d em %4d s  %s%n",
                    t.getId(), t.getType(), t.getIntervalSeconds(), t.getIntervalSeconds(), t.getInputDir());
            n++;
        }
        System.out.println(n + " tarefa(s).");
    }

    private static void listExecutions(SchedulerGrpc.SchedulerBlockingStub stub, Scanner in) {
        String taskId = read(in, "Id da tarefa? ");
        Iterator<Execution> it = stub.listExecutions(TaskId.newBuilder().setId(taskId).build());
        int n = 0;
        while (it.hasNext()) {
            System.out.println("  " + format(it.next()));
            n++;
        }
        System.out.println(n + " execução(ões).");
    }

    /** Subscrição com o stub não bloqueante: imprime as mudanças até se carregar Enter, depois cancela a chamada. */
    private static void watchExecutions(SchedulerGrpc.SchedulerStub stub, Scanner in) {
        // "var" mantém o tipo da classe anónima, para se poder chamar o método cancel() definido nela
        var observer = new ClientResponseObserver<Empty, Execution>() {
            private ClientCallStreamObserver<Empty> call;

            @Override
            public void beforeStart(ClientCallStreamObserver<Empty> requestStream) {
                this.call = requestStream;
            }

            @Override
            public void onNext(Execution e) {
                System.out.println("  [watch] " + format(e));
            }

            @Override
            public void onError(Throwable t) {
                Status s = Status.fromThrowable(t);
                if (s.getCode() != Status.Code.CANCELLED) {
                    System.out.println("  [watch] terminou com erro: " + s.getCode() + " - " + s.getDescription());
                }
            }

            @Override
            public void onCompleted() {
                System.out.println("  [watch] o agendador terminou a subscrição.");
            }

            void cancel() {
                if (call != null) {
                    call.cancel("cancelado pelo utilizador", null);
                }
            }
        };
        stub.watchExecutions(Empty.getDefaultInstance(), observer);
        System.out.println("A observar as execuções. Enter para parar.");
        in.nextLine();
        observer.cancel();
    }

    private static String format(Execution e) {
        StringBuilder sb = new StringBuilder(String.format("%-24s %-10s planeada %s",
                e.getExecId(), e.getState(), HMS.format(Instant.ofEpochSecond(e.getScheduledTime()))));
        if (!e.getResultPath().isEmpty()) {
            sb.append("  resultado=").append(e.getResultPath());
        }
        if (!e.getError().isEmpty()) {
            sb.append("  erro=").append(e.getError());
        }
        return sb.toString();
    }

    private static int menu(Scanner in) {
        System.out.println();
        System.out.println("    MENU");
        System.out.println(" 1 - RegisterTask");
        System.out.println(" 2 - TriggerNow");
        System.out.println(" 3 - ListTasks");
        System.out.println(" 4 - ListExecutions");
        System.out.println(" 5 - WatchExecutions");
        System.out.println("99 - Sair");
        if (!in.hasNextLine()) {
            return 99;
        }
        try {
            return Integer.parseInt(in.nextLine().trim());
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static String read(Scanner in, String prompt) {
        System.out.print(prompt);
        return in.nextLine().trim();
    }

    private static int readInt(Scanner in, String prompt) {
        while (true) {
            try {
                return Integer.parseInt(read(in, prompt));
            } catch (NumberFormatException e) {
                System.out.println("Escreva um número inteiro.");
            }
        }
    }
}
