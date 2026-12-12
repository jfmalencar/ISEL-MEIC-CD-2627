package cron.scheduler;

/**
 * Mensagens trocadas entre as réplicas do agendador no grupo Spread (enunciado 5.4).
 *
 *  - OP: uma alteração ao estado (REGISTER, DISPATCHED ou FINISHED = DONE/FAILED), difundida ao grupo com ordem
 *    total e aplicada por todas as réplicas, incluindo a que a enviou;
 *  - TRIGGER: pedido de TriggerNow recebido por uma réplica; só o líder o executa (publica o job e difunde DISPATCHED);
 *  - STATE: estado completo enviado a uma réplica que entrou no grupo (state transfer), por unicast.
 *
 * É um só record com campos opcionais (os que não se aplicam ficam a null), para a conversão em JSON ser simples
 * (ver GroupCodec). Usar as fábricas em vez do construtor.
 *
 * @param origin  nome da réplica que enviou
 * @param opId    identificador do pedido (origem#n), para a origem saber quando a sua operação foi aplicada
 */
public record GroupMessage(Kind kind, String origin, String opId,
                           SchedulerState.Register register,
                           SchedulerState.Dispatched dispatched,
                           SchedulerState.Finished finished,
                           String taskId, Long scheduledTime,
                           SchedulerState.Snapshot snapshot) {

    public enum Kind { OP, TRIGGER, STATE }

    public static GroupMessage op(String origin, String opId, SchedulerState.Op op) {
        return switch (op) {
            case SchedulerState.Register r -> new GroupMessage(Kind.OP, origin, opId, r, null, null, null, null, null);
            case SchedulerState.Dispatched d -> new GroupMessage(Kind.OP, origin, opId, null, d, null, null, null, null);
            case SchedulerState.Finished f -> new GroupMessage(Kind.OP, origin, opId, null, null, f, null, null, null);
        };
    }

    public static GroupMessage trigger(String origin, String taskId, long scheduledTime) {
        return new GroupMessage(Kind.TRIGGER, origin, null, null, null, null, taskId, scheduledTime, null);
    }

    public static GroupMessage state(String origin, SchedulerState.Snapshot snapshot) {
        return new GroupMessage(Kind.STATE, origin, null, null, null, null, null, null, snapshot);
    }

    /** A operação de uma mensagem OP. */
    public SchedulerState.Op op() {
        if (register != null) {
            return register;
        }
        if (dispatched != null) {
            return dispatched;
        }
        if (finished != null) {
            return finished;
        }
        throw new IllegalStateException("mensagem OP sem operação");
    }
}
