package cron.scheduler;

import cron.grpc.Execution;
import io.grpc.stub.ServerCallStreamObserver;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Clientes ligados ao WatchExecutions: cada mudança de estado de uma execução é-lhes enviada a partir do momento
 * em que se ligam, até se desligarem (enunciado 3.2).
 *
 * {@link #notify} só é chamado na thread de estado, por isso nunca há dois onNext em simultâneo no mesmo
 * observer (um StreamObserver não é thread-safe).
 */
public final class ExecutionWatchers {

    private final List<ServerCallStreamObserver<Execution>> watchers = new CopyOnWriteArrayList<>();

    public void add(ServerCallStreamObserver<Execution> observer) {
        // quando o cliente cancela ou a ligação cai, deixa de receber (evita fugas e exceções no onNext)
        observer.setOnCancelHandler(() -> {
            watchers.remove(observer);
            System.out.println("[watch] cliente desligado (" + watchers.size() + " ligados)");
        });
        watchers.add(observer);
        System.out.println("[watch] cliente ligado (" + watchers.size() + " ligados)");
    }

    public void notify(SchedulerState.ExecutionRecord e) {
        if (watchers.isEmpty()) {
            return;
        }
        Execution msg = Protos.toProto(e);
        for (ServerCallStreamObserver<Execution> w : watchers) {
            try {
                if (w.isCancelled()) {
                    watchers.remove(w);
                } else {
                    w.onNext(msg);
                }
            } catch (RuntimeException ex) {
                watchers.remove(w);
            }
        }
    }

    /** Ao desligar o servidor: termina os streams abertos. */
    public void closeAll() {
        for (ServerCallStreamObserver<Execution> w : watchers) {
            try {
                w.onCompleted();
            } catch (RuntimeException ignored) {
                // o cliente já se desligou
            }
        }
        watchers.clear();
    }
}
