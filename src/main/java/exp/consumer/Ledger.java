package exp.consumer;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;

/**
 * 인스턴스별 건수 장부. 파일을 메모리 매핑해 매 건 갱신하므로 프로세스가 SIGKILL 로 죽어도
 * 커널 페이지 캐시에 남은 마지막 값이 그대로 남는다(공유 매핑).
 * 칸: 0 첫 소비 seq, 8 마지막으로 비운 seq, 16 비운 건수, 24 소비 건수, 32 갱신 시각 ms.
 */
public final class Ledger {
    private final MappedByteBuffer m;

    public Ledger(File f) {
        try (RandomAccessFile raf = new RandomAccessFile(f, "rw")) {
            m = raf.getChannel().map(FileChannel.MapMode.READ_WRITE, 0, 64);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        m.putLong(0, -1);
        m.putLong(8, -1);
    }

    public synchronized void consumed(long seq) {
        if (m.getLong(0) < 0) m.putLong(0, seq);
        m.putLong(24, m.getLong(24) + 1);
        m.putLong(32, System.currentTimeMillis());
    }

    public synchronized void drained(long seq) {
        m.putLong(8, seq);
        m.putLong(16, m.getLong(16) + 1);
        m.putLong(32, System.currentTimeMillis());
    }
}
