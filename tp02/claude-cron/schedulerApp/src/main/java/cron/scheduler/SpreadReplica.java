package cron.scheduler;

import spread.AdvancedMessageListener;
import spread.MembershipInfo;
import spread.SpreadConnection;
import spread.SpreadException;
import spread.SpreadGroup;
import spread.SpreadMessage;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;

/**
 * Ligação de uma réplica do agendador ao Spread (fase 3): implementa o transporte do {@link ReplicaCore}.
 *
 *  - liga-se a um daemon com o nome da réplica como nome privado (ex.: s1 → grupo privado #s1#&lt;daemon&gt;) e
 *    pede as notificações de membership;
 *  - entra no grupo "sched";
 *  - difunde com SAFE_MESS: ordem total e entrega só quando todos os daemons têm a mensagem (CD-06.2 p18). Com AGREED,
 *    o líder podia entregar um estado, fazer o ack de results e falhar antes de os outros o receberem;
 *  - o STATE vai por unicast para o grupo privado do membro que entrou;
 *  - o listener do Spread não faz nada ao estado: entrega mensagens e vistas à thread de estado, pela ordem em que
 *    chegam. As exceções são apanhadas, porque uma exceção num callback terminava a thread de receção do Spread
 *    e a réplica deixava de receber mensagens sem aviso (SafeListener do lab07).
 */
public final class SpreadReplica implements ReplicaCore.Transport {

    private final String name;
    private final String groupName;
    private final Executor stateThread;
    private final SpreadConnection connection = new SpreadConnection();
    private SpreadGroup group;
    private ReplicaCore core;
    // nome da réplica -> grupo privado (#s2#daemon), da última vista; só usado na thread de estado
    private Map<String, String> privateGroups = new HashMap<>();

    public SpreadReplica(String name, String groupName, Executor stateThread) {
        if (name.length() > 10 || name.contains("#")) {
            throw new IllegalArgumentException("o nome da réplica é o nome privado no Spread: no máximo 10 caracteres, sem '#'");
        }
        this.name = name;
        this.groupName = groupName;
        this.stateThread = stateThread;
    }

    /** Liga o transporte ao núcleo da réplica (tem de ser chamado antes de join). */
    public void attach(ReplicaCore core) {
        this.core = core;
    }

    public void connect(String daemonHost, int daemonPort) throws Exception {
        connection.connect(InetAddress.getByName(daemonHost), daemonPort, name, false, true);
        connection.add(listener());
        System.out.printf("[spread] %s ligado ao daemon %s:%d (grupo privado %s)%n",
                name, daemonHost, daemonPort, connection.getPrivateGroup());
    }

    public void join() throws SpreadException {
        if (core == null) {
            throw new IllegalStateException("attach(core) antes de join()");
        }
        group = new SpreadGroup();
        group.join(connection, groupName);
    }

    public void close() {
        try {
            if (group != null) {
                group.leave();
            }
            connection.disconnect();
        } catch (SpreadException ignored) {
            // a ligação já pode ter caído
        }
    }

    // ------------------------------------------------------------------ ReplicaCore.Transport

    @Override
    public void multicast(GroupMessage message) throws SpreadException {
        send(groupName, message);
    }

    @Override
    public void sendTo(String member, GroupMessage message) throws SpreadException {
        String target = privateGroups.get(member);
        if (target == null) {
            throw new SpreadException("membro desconhecido na vista: " + member);
        }
        send(target, message);
    }

    private void send(String destination, GroupMessage message) throws SpreadException {
        SpreadMessage msg = new SpreadMessage();
        msg.setSafe();
        msg.addGroup(destination);
        msg.setData(GroupCodec.encode(message));
        connection.multicast(msg);
    }

    // ------------------------------------------------------------------ receção

    private AdvancedMessageListener listener() {
        return new AdvancedMessageListener() {
            @Override
            public void regularMessageReceived(SpreadMessage msg) {
                try {
                    GroupMessage m = GroupCodec.decode(msg.getData());
                    stateThread.execute(() -> core.onMessage(m));
                } catch (Exception e) {
                    System.err.println("[spread] mensagem ignorada: " + e.getMessage());
                }
            }

            @Override
            public void membershipMessageReceived(SpreadMessage msg) {
                try {
                    MembershipInfo info = msg.getMembershipInfo();
                    // só interessam as vistas regulares do grupo dos agendadores
                    if (!info.isRegularMembership() || info.getGroup() == null
                            || !groupName.equals(info.getGroup().toString())) {
                        return;
                    }
                    List<String> names = new ArrayList<>();
                    Map<String, String> groups = new HashMap<>();
                    for (SpreadGroup member : info.getMembers()) {
                        if (member == null) {
                            continue;
                        }
                        String privateGroup = member.toString();          // #s1#daemon
                        String replica = replicaName(privateGroup);
                        names.add(replica);
                        groups.put(replica, privateGroup);
                    }
                    stateThread.execute(() -> {
                        privateGroups = groups;
                        core.onView(names);
                    });
                } catch (Exception e) {
                    System.err.println("[spread] vista ignorada: " + e);
                }
            }
        };
    }

    /** "#s1#daemon" → "s1" */
    static String replicaName(String privateGroup) {
        String[] parts = privateGroup.split("#");
        return parts.length >= 2 ? parts[1] : privateGroup;
    }
}
