package cron.worker;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import cron.common.JobMessage;
import cron.common.Json;
import cron.common.ResultMessage;
import cron.common.Topology;

import java.io.IOException;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.TimeoutException;

/**
 * Consome as filas jobs.&lt;tipo&gt; com ack manual (enunciado 3.3 e 4.2).
 *
 * Por job: executa, publica o estado no exchange "results" (com confirmação do broker) e SÓ DEPOIS faz o ack.
 * Se o worker morrer antes do ack, o RabbitMQ reentrega o job a outro worker (at-least-once); se morrer depois
 * de publicar e antes do ack, o estado chega repetido e o agendador ignora-o (atualizações idempotentes).
 *
 * basicQos(1, true): no máximo 1 job sem ack em todo o canal, mesmo a consumir várias filas. Assim um worker
 * ocupado não retém jobs que outros workers livres podiam executar.
 */
public final class JobConsumer {

    private static final DateTimeFormatter HMS = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final long CONFIRM_TIMEOUT_MS = 5_000;
    private static final long RETRY_PAUSE_MS = 2_000;

    private final String workerName;
    private final Channel jobs;        // consumo e acks (thread do consumidor)
    private final Channel results;     // publicação dos estados, com confirms
    private final JobExecutor executor;

    public JobConsumer(String workerName, Channel jobs, Channel results, JobExecutor executor) throws IOException {
        this.workerName = workerName;
        this.jobs = jobs;
        this.results = results;
        this.executor = executor;
        jobs.basicQos(1, true);
        results.confirmSelect();
    }

    public void start(List<String> types) throws IOException {
        for (String type : types) {
            jobs.basicConsume(Topology.jobQueue(type), false, onDeliver(),
                    tag -> System.err.printf("[%s] consumidor %s cancelado pelo broker%n", workerName, tag));
            System.out.printf("[%s] a consumir %s%n", workerName, Topology.jobQueue(type));
        }
    }

    private DeliverCallback onDeliver() {
        return (tag, delivery) -> handle(delivery);
    }

    private void handle(Delivery delivery) throws IOException {
        long deliveryTag = delivery.getEnvelope().getDeliveryTag();
        JobMessage job;
        try {
            job = Json.fromBytes(delivery.getBody(), JobMessage.class);
        } catch (IllegalArgumentException e) {
            System.err.printf("[%s] job inválido descartado: %s%n", workerName, e.getMessage());
            jobs.basicNack(deliveryTag, false, false);
            return;
        }
        System.out.printf("%s [%s] job %s (%s)%s%n", LocalTime.now().format(HMS), workerName, job.execId(),
                job.type(), delivery.getEnvelope().isRedeliver() ? "  ** REENTREGA **" : "");
        try {
            ResultMessage result = executor.execute(job);
            publish(result);                                   // 1) publicar o estado
            jobs.basicAck(deliveryTag, false);                 // 2) só depois o ack
            System.out.printf("%s [%s] %s -> %s (ack)%n", LocalTime.now().format(HMS), workerName,
                    job.execId(), result.state());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            // sem ack: o job volta à fila quando a ligação fechar
        } catch (IOException | TimeoutException e) {
            System.err.printf("[%s] falha a publicar o estado de %s: %s; job reposto na fila%n",
                    workerName, job.execId(), e.getMessage());
            jobs.basicNack(deliveryTag, false, true);
        } catch (RuntimeException e) {
            // erro de infraestrutura (ex.: Docker inacessível): não é falha da tarefa, por isso não se publica FAILED.
            // O job volta à fila para este ou outro worker. Uma exceção que saísse deste callback fazia o cliente
            // RabbitMQ fechar o canal, e o worker deixava de receber jobs sem aviso.
            System.err.printf("[%s] erro a executar %s: %s; job reposto na fila%n", workerName, job.execId(), e);
            pauseBeforeRetry();
            jobs.basicNack(deliveryTag, false, true);
        }
    }

    /** Evita um ciclo apertado de reentregas quando o problema é deste worker (ex.: Docker parado). */
    private static void pauseBeforeRetry() {
        try {
            Thread.sleep(RETRY_PAUSE_MS);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private void publish(ResultMessage result) throws IOException, InterruptedException, TimeoutException {
        results.basicPublish(Topology.RESULTS_EXCHANGE, "", Topology.PERSISTENT_JSON, Json.toBytes(result));
        if (!results.waitForConfirms(CONFIRM_TIMEOUT_MS)) {
            throw new IOException("o broker rejeitou o estado de " + result.execId());
        }
    }
}
