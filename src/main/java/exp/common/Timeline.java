package exp.common;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;

/** 줄 단위 CSV 기록. 매 줄 flush 해서 SIGKILL 뒤에도 남긴다. */
public final class Timeline implements AutoCloseable {
    private final PrintWriter w;
    private final long t0;

    public Timeline(String path, String header, long t0) {
        try {
            this.w = new PrintWriter(new FileWriter(path, true));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        this.t0 = t0;
        w.println(header);
        w.flush();
    }

    public synchronized void row(Object... cols) {
        StringBuilder sb = new StringBuilder();
        sb.append(System.currentTimeMillis() - t0);
        for (Object c : cols) sb.append(',').append(c);
        w.println(sb);
        w.flush();
    }

    @Override public void close() { w.close(); }
}
