package cron.scheduler;

import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import cron.common.Json;
import cron.common.ResultMessage;
import cron.common.Topology;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Consome a fila "results" com ack manual (enunciado 3.3).
 *
 * Por cada mensagem: submete DONE/FAILED na thread de estado, espera que seja aplicado e só depois faz o ack.
 * Na fase 3 isto é a regra "ack de results só depois de difundir o estado" (5.3): se o agendador falhar antes,
 * a mensagem volta à fila e é consumida pelo novo líder. Como as atualizações são idempotentes, um resultado
 * repetido não estraga nada.
 *
 * Os callbacks e os acks correm na thread do consumidor deste canal (os canais não são thread-safe).
 */
public final class ResultConsumer {

    private static final long APPLY_TIMEOUT_S = 30;

    private final Channel channel;
    private final ExecutorService stateThread;
    private final StateLog log;
    private volatile String consumerTag;

    public ResultConsumer(Channel channel, ExecutorService stateThread, StateLog log) throws IOException {
        this.channel = channel;
        this.stateThread = stateThread;
        this.log = log;
        channel.basicQos(50);
    }

    /** Começa a consumir (na fase 3: quando esta réplica passa a líder). */
    public synchronized void start() throws IOException {
        if (consumerTag == null) {
            consumerTag = channel.basicConsume(Topology.RESULTS_QUEUE, false, onDeliver(), onCancel());
        }
    }

    /** Deixa de consumir (na fase 3: quando esta réplica deixa de ser líder). As mensagens sem ack voltam à fila. */
    public synchronized void stop() throws IOException {
        if (consumerTag != null) {
            channel.basicCancel(consumerTag);
            consumerTag = null;
        }
    }

    private DeliverCallback onDeliver() {
        return (tag, delivery) -> {
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            SchedulerState.Finished op;
            try {
                op = toOp(Json.fromBytes(delivery.getBody(), ResultMessage.class));
            } catch (IllegalArgumentException e) {
                // mensagem malformada: não adianta repô-la na fila, seria sempre rejeitada
                System.err.println("[results] mensagem inválida descartada: " + e.getMessage());
                channel.basicNack(deliveryTag, false, false);
                return;
            }
            try {
                // aplicar na thread de estado e esperar que a operação seja aplicada (na fase 3: difundida e entregue)
                CompletableFuture<Boolean> applied = CompletableFuture
                        .supplyAsync(() -> log.submit(op), stateThread)
                        .thenCompose(f -> f);
                applied.get(APPLY_TIMEOUT_S, TimeUnit.SECONDS);
                channel.basicAck(deliveryTag, false);
                System.out.printf("[results] %s %s%n", op.execId(), op.state());
            } catch (Exception e) {
                // não foi aplicada: repor na fila para nova tentativa
                System.err.println("[results] falha a aplicar " + op.execId() + ": " + e);
                channel.basicNack(deliveryTag, false, true);
            }
        };
    }

    private CancelCallback onCancel() {
        return tag -> System.err.println("[results] consumidor cancelado pelo broker (fila apagada?)");
    }

    private static SchedulerState.Finished toOp(ResultMessage r) {
        if (r.execId() == null || r.execId().isBlank()) {
            throw new IllegalArgumentException("exec_id em falta");
        }
        SchedulerState.ExecState s = switch (r.state() == null ? "" : r.state()) {
            case ResultMessage.DONE -> SchedulerState.ExecState.DONE;
            case ResultMessage.FAILED -> SchedulerState.ExecState.FAILED;
            default -> throw new IllegalArgumentException("estado inválido: " + r.state());
        };
        return new SchedulerState.Finished(r.execId(), s, r.resultPath(), r.error());
    }
}
