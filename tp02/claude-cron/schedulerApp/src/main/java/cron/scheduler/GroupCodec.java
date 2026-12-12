package cron.scheduler;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import java.nio.charset.StandardCharsets;

/** Conversão das mensagens do grupo de agendadores de e para JSON (UTF-8), para enviar no Spread. */
final class GroupCodec {

    private static final Gson GSON = new Gson();

    private GroupCodec() { }

    static byte[] encode(GroupMessage message) {
        return GSON.toJson(message).getBytes(StandardCharsets.UTF_8);
    }

    /** @throws IllegalArgumentException se a mensagem não for válida */
    static GroupMessage decode(byte[] data) {
        try {
            GroupMessage m = GSON.fromJson(new String(data, StandardCharsets.UTF_8), GroupMessage.class);
            if (m == null || m.kind() == null) {
                throw new IllegalArgumentException("mensagem sem tipo");
            }
            if (m.kind() == GroupMessage.Kind.OP) {
                m.op();    // valida que traz uma operação
            }
            return m;
        } catch (JsonParseException | IllegalStateException e) {
            throw new IllegalArgumentException("mensagem do grupo inválida: " + e.getMessage(), e);
        }
    }
}
