package cron.common;

/**
 * Regra para o input_dir de uma tarefa: só caminhos relativos dentro de input/ (ex.: input/sales).
 *
 * O contentor tp2-tasks resolve os caminhos a partir de /data (a sua diretoria de trabalho), e o mesmo caminho
 * absoluto não existe nos dois lados (ex.: C:\...\data no anfitrião Windows, /data no contentor). Por isso só se
 * aceita a forma relativa, que funciona igual no PC, nas VMs e no volume Gluster.
 *
 * Usada pelo agendador (RegisterTask rejeita com INVALID_ARGUMENT) e pelo worker (verifica outra vez antes de
 * lançar o contentor). Sem dependências externas.
 */
public final class InputDirs {

    public static final String PREFIX = "input/";

    private InputDirs() { }

    /**
     * @return null se o caminho for válido; senão a descrição do problema
     */
    public static String problem(String inputDir) {
        if (inputDir == null || inputDir.isBlank()) {
            return "input_dir em falta (ex.: input/sales)";
        }
        String d = inputDir.trim();
        if (d.contains("\\") || d.contains(":")) {
            return "input_dir tem de ser um caminho relativo com '/' (ex.: input/sales), não um caminho do Windows: " + d;
        }
        if (!d.startsWith(PREFIX) || d.length() == PREFIX.length()) {
            return "input_dir tem de estar dentro de input/ (ex.: input/sales, input/documents): " + d;
        }
        String rest = d.endsWith("/") ? d.substring(0, d.length() - 1) : d;
        for (String segment : rest.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                return "input_dir não pode ter segmentos vazios, '.' ou '..': " + d;
            }
            if (segment.chars().anyMatch(c -> Character.isISOControl(c))) {
                return "input_dir tem caracteres de controlo";
            }
        }
        return null;
    }

    /** Forma normalizada (sem espaços nas pontas nem '/' final). Só chamar com caminhos válidos. */
    public static String normalize(String inputDir) {
        String d = inputDir.trim();
        return d.endsWith("/") ? d.substring(0, d.length() - 1) : d;
    }
}
