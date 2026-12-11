package cron.common;

import java.util.HashMap;
import java.util.Map;

/**
 * Argumentos de linha de comandos no formato "--chave valor" e "--opcao" (sem valor).
 * Ex.: --name s1 --port 9000 --rabbit amqp://guest:guest@localhost:5672 --reset-queues
 */
public final class Args {

    private final Map<String, String> values = new HashMap<>();

    public Args(String[] args) {
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (!a.startsWith("--")) {
                throw new IllegalArgumentException("Argumento inesperado: " + a);
            }
            String key = a.substring(2);
            boolean hasValue = i + 1 < args.length && !args[i + 1].startsWith("--");
            values.put(key, hasValue ? args[++i] : "true");
        }
    }

    public String get(String key, String defaultValue) {
        return values.getOrDefault(key, defaultValue);
    }

    public int getInt(String key, int defaultValue) {
        String v = values.get(key);
        try {
            return v == null ? defaultValue : Integer.parseInt(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + key + " tem de ser um inteiro: " + v);
        }
    }

    public boolean has(String flag) {
        return values.containsKey(flag);
    }
}
