package cron.scheduler;

import java.io.IOException;

/**
 * Papel de líder na fase 3 (enunciado 5.5): só o líder dispara tarefas e consome a fila results.
 * Uma réplica que deixa de ser líder deixa de disparar e cancela o seu consumidor de results.
 * Os métodos são chamados na thread de estado, pelo ReplicaCore.
 */
final class Leadership implements ReplicaCore.Events {

    private final String name;
    private Ticker ticker;
    private ResultConsumer results;

    Leadership(String name) {
        this.name = name;
    }

    /** O Ticker e o ResultConsumer são criados depois do ReplicaCore (dependem do StateLog). */
    void bind(Ticker ticker, ResultConsumer results) {
        this.ticker = ticker;
        this.results = results;
    }

    @Override
    public void onLeadershipChanged(boolean leader) {
        // ao ligar, o primeiro tick dispara as ocorrências em atraso com o scheduledTime original
        ticker.setEnabled(leader);
        try {
            if (leader) {
                results.start();
            } else {
                results.stop();
            }
        } catch (IOException e) {
            System.err.println("[" + name + "] falha a " + (leader ? "iniciar" : "cancelar")
                    + " o consumidor de results: " + e.getMessage());
        }
        System.out.println("[" + name + "] " + (leader
                ? "líder: dispara tarefas e consome results"
                : "não é líder: não dispara nem consome results"));
    }

    @Override
    public void onReady() {
        // nada a fazer: os pedidos gRPC passam a ser aceites porque o ReplicaCore fica pronto
    }

    @Override
    public void onTrigger(String taskId, long scheduledTime) {
        ticker.fireTrigger(taskId, scheduledTime);
    }
}
