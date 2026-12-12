package cron.scheduler;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Vista atual do grupo de agendadores e regras de liderança (enunciado 5.2). Lógica pura, sem Spread.
 *
 *  - líder = membro com o nome mais baixo na vista; todas as réplicas recebem as mesmas vistas pela mesma ordem,
 *    por isso chegam à mesma conclusão sem trocar mensagens;
 *  - quórum: só há líder se a vista tiver a maioria das réplicas configuradas (2 de 3).
 *
 * Os membros são identificados pelo nome da réplica (ex.: "s1"), que é o nome privado da ligação ao Spread.
 */
public final class GroupView {

    /** Resultado de aplicar uma vista nova: quem entrou e quem saiu em relação à anterior. */
    public record Change(Set<String> joined, Set<String> left, boolean selfJoined) { }

    private final String self;
    private final int configuredReplicas;
    private TreeSet<String> members = new TreeSet<>();   // ordenados: o primeiro é o líder

    public GroupView(String self, int configuredReplicas) {
        if (configuredReplicas < 1) {
            throw new IllegalArgumentException("configuredReplicas tem de ser >= 1");
        }
        this.self = self;
        this.configuredReplicas = configuredReplicas;
    }

    /** Aplica uma vista nova (lista de nomes das réplicas presentes no grupo). */
    public Change update(List<String> newMembers) {
        TreeSet<String> next = new TreeSet<>(newMembers);
        TreeSet<String> joined = new TreeSet<>(next);
        joined.removeAll(members);
        TreeSet<String> left = new TreeSet<>(members);
        left.removeAll(next);
        boolean selfJoined = !members.contains(self) && next.contains(self);
        members = next;
        return new Change(Collections.unmodifiableSet(joined), Collections.unmodifiableSet(left), selfJoined);
    }

    public Set<String> members() {
        return Collections.unmodifiableSet(members);
    }

    /** Maioria das réplicas configuradas: 2 de 3, 3 de 5, ... */
    public int quorum() {
        return configuredReplicas / 2 + 1;
    }

    public boolean hasQuorum() {
        return members.size() >= quorum();
    }

    /** Nome do líder, ou null se não houver quórum (sem maioria ninguém dispara nem consome results). */
    public String leader() {
        return hasQuorum() && !members.isEmpty() ? members.first() : null;
    }

    public boolean isSelfLeader() {
        return self.equals(leader());
    }

    public boolean isAlone() {
        return members.size() == 1 && members.contains(self);
    }

    @Override
    public String toString() {
        return members + " (quórum " + quorum() + "/" + configuredReplicas + ", líder " + (leader() == null ? "nenhum" : leader()) + ")";
    }
}
