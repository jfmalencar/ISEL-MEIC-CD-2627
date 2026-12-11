package cron.common;

import java.util.List;

/** Tipos de tarefa predefinidos (enunciado, 1.1). Cada tipo tem a sua fila jobs.&lt;tipo&gt;. */
public final class TaskTypes {

    public static final List<String> ALL = List.of("report", "archive", "checksum");

    private TaskTypes() { }

    public static boolean isValid(String type) {
        return type != null && ALL.contains(type);
    }
}
