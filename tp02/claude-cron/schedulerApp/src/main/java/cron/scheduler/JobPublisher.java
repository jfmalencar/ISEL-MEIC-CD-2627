package cron.scheduler;

import com.rabbitmq.client.Channel;
import cron.common.JobMessage;
import cron.common.Json;
import cron.common.Topology;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

/**
 * Publica jobs no exchange "jobs" (direct) com routing key = tipo, em mensagens persistentes.
 *
 * Usa publisher confirms: publish só retorna quando o broker confirmou que tem a mensagem. Sem isto, "publicar
 * antes de difundir DISPATCHED" (enunciado 5.3) não garantia nada, porque basicPublish é assíncrono.
 *
 * O canal é exclusivo desta classe e só é usado na thread de estado (os canais não são thread-safe).
 */
public final class JobPublisher {

    private static final long CONFIRM_TIMEOUT_MS = 5_000;

    private final Channel channel;

    public JobPublisher(Channel channel) throws IOException {
        this.channel = channel;
        channel.confirmSelect();
    }

    public void publish(JobMessage job) throws IOException, InterruptedException, TimeoutException {
        channel.basicPublish(Topology.JOBS_EXCHANGE, job.type(), Topology.PERSISTENT_JSON, Json.toBytes(job));
        // waitForConfirms e não waitForConfirmsOrDie: a versão "OrDie" fecha o canal ao primeiro nack ou timeout,
        // e o agendador deixava de conseguir publicar. Assim, uma falha só afeta esta ocorrência (tenta no tick seguinte).
        if (!channel.waitForConfirms(CONFIRM_TIMEOUT_MS)) {     // TimeoutException se o broker não responder
            throw new IOException("o broker rejeitou o job " + job.execId());
        }
    }
}
