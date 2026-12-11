package cron.common;

import com.google.gson.FieldNamingPolicy;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParseException;

import java.nio.charset.StandardCharsets;

/**
 * Conversão das mensagens RabbitMQ de e para JSON (UTF-8).
 * Os nomes dos campos Java (execId) passam a snake_case (exec_id), como nos exemplos do enunciado.
 */
public final class Json {

    private static final Gson GSON = new GsonBuilder()
            .setFieldNamingPolicy(FieldNamingPolicy.LOWER_CASE_WITH_UNDERSCORES)
            .create();

    private Json() { }

    public static byte[] toBytes(Object value) {
        return GSON.toJson(value).getBytes(StandardCharsets.UTF_8);
    }

    /** @throws IllegalArgumentException se o conteúdo não for JSON válido para o tipo pedido */
    public static <T> T fromBytes(byte[] body, Class<T> type) {
        try {
            T value = GSON.fromJson(new String(body, StandardCharsets.UTF_8), type);
            if (value == null) {
                throw new IllegalArgumentException("mensagem vazia");
            }
            return value;
        } catch (JsonParseException e) {
            throw new IllegalArgumentException("JSON inválido: " + e.getMessage(), e);
        }
    }
}
