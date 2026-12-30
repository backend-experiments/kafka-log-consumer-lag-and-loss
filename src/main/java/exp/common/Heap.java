package exp.common;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;

/** 체크포인트 라이브 힙: System.gc() 직후 사용 힙. */
public final class Heap {
    private static final MemoryMXBean MX = ManagementFactory.getMemoryMXBean();

    public static long usedNow() { return MX.getHeapMemoryUsage().getUsed(); }

    public static synchronized long liveAfterGc() {
        System.gc();
        System.gc();
        return MX.getHeapMemoryUsage().getUsed();
    }
}
