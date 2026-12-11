package cron.scheduler;

import cron.grpc.Execution;
import cron.grpc.TaskDef;

/** Conversão entre o estado interno e as mensagens do contrato gRPC. */
final class Protos {

    private Protos() { }

    static TaskDef toProto(SchedulerState.TaskDefinition t) {
        return TaskDef.newBuilder()
                .setId(t.id())
                .setType(t.type())
                .setIntervalSeconds(t.intervalSeconds())
                .setInputDir(t.inputDir())
                .build();
    }

    static Execution toProto(SchedulerState.ExecutionRecord e) {
        return Execution.newBuilder()
                .setExecId(e.execId())
                .setTaskId(e.taskId())
                .setScheduledTime(e.scheduledTime())
                .setState(e.state().name())
                .setResultPath(e.resultPath())
                .setError(e.error())
                .build();
    }
}
