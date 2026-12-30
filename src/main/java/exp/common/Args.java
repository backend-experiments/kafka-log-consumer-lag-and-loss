package exp.common;

import java.util.HashMap;
import java.util.Map;

/** --key=value 꼴 인자를 읽는다. */
public final class Args {
    private final Map<String, String> m = new HashMap<>();

    public Args(String[] args) {
        for (String a : args) {
            if (!a.startsWith("--")) continue;
            int i = a.indexOf('=');
            if (i < 0) m.put(a.substring(2), "true");
            else m.put(a.substring(2, i), a.substring(i + 1));
        }
    }

    public String str(String k, String def) { return m.getOrDefault(k, def); }
    public String req(String k) {
        String v = m.get(k);
        if (v == null) throw new IllegalArgumentException("missing --" + k);
        return v;
    }
    public int i(String k, int def) { return m.containsKey(k) ? Integer.parseInt(m.get(k)) : def; }
    public long l(String k, long def) { return m.containsKey(k) ? Long.parseLong(m.get(k)) : def; }
    public boolean b(String k, boolean def) { return m.containsKey(k) ? Boolean.parseBoolean(m.get(k)) : def; }
}
