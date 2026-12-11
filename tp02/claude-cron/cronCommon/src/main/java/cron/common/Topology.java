package cron.common;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.io.IOException;

/**
 * Topologia RabbitMQ do TP2 (enunciado, 3.3), definida num só sítio para o agendador e os workers:
 *
 *   exchange jobs (direct, durável) --routing key = tipo--> filas jobs.report | jobs.archive | jobs.checksum
 *   exchange results (fanout, durável) --> fila results (consumida pelo agendador)
 *
 * Filas duráveis e mensagens persistentes: admite-se que um job publicado não se perde.
 * A declaração é idempotente, por isso todos os componentes a fazem ao arrancar e a ordem de arranque não importa.
 */
public final class Topology {

    public static final String JOBS_EXCHANGE = "jobs";
    public static final String RESULTS_EXCHANGE = "results";
    public static final String RESULTS_QUEUE = "results";

    /** Propriedades das mensagens publicadas: persistentes (deliveryMode 2) e em JSON. */
    public static final AMQP.BasicProperties PERSISTENT_JSON = new AMQP.BasicProperties.Builder()
            .contentType("application/json")
            .contentEncoding("UTF-8")
            .deliveryMode(2)
            .build();

    private Topology() { }

    public static String jobQueue(String type) {
        return "jobs." + type;
    }

    public static void declare(Channel ch) throws IOException {
        ch.exchangeDeclare(JOBS_EXCHANGE, BuiltinExchangeType.DIRECT, true);
        for (String type : TaskTypes.ALL) {
            String queue = jobQueue(type);
            // durable=true, exclusive=false, autoDelete=false
            ch.queueDeclare(queue, true, false, false, null);
            ch.queueBind(queue, JOBS_EXCHANGE, type);
        }
        ch.exchangeDeclare(RESULTS_EXCHANGE, BuiltinExchangeType.FANOUT, true);
        ch.queueDeclare(RESULTS_QUEUE, true, false, false, null);
        ch.queueBind(RESULTS_QUEUE, RESULTS_EXCHANGE, "");
    }

    /**
     * Esvazia as filas. Útil nas demonstrações: as filas são duráveis e guardam jobs e resultados
     * de execuções anteriores, mas o estado do agendador só existe em memória.
     */
    public static void purge(Channel ch) throws IOException {
        for (String type : TaskTypes.ALL) {
            ch.queuePurge(jobQueue(type));
        }
        ch.queuePurge(RESULTS_QUEUE);
    }

    /**
     * Liga ao broker a partir de um URI amqp://user:pass@host:5672 (como no lab06).
     * Nota: o utilizador guest do RabbitMQ só aceita ligações a partir de localhost.
     */
    public static Connection connect(String uri, String connectionName) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(uri);
        return factory.newConnection(connectionName);
    }
}
