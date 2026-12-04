package exp.q1;

import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.atomic.AtomicLong;

/** 내보내는 쪽 버퍼. cap 이 0 이면 상한 없음, 아니면 넘칠 때 오래된 것부터 버린다. */
public class OutputBuffer {
    private final LinkedBlockingDeque<LogLine> q = new LinkedBlockingDeque<>();
    private final int cap;
    final AtomicLong dropped = new AtomicLong();
    final AtomicLong drained = new AtomicLong();
    final AtomicLong drainedBytes = new AtomicLong();
    volatile int peak;

    OutputBuffer(int cap) { this.cap = cap; }

    void add(LogLine l) {
        if (cap > 0) {
            while (q.size() >= cap) {
                if (q.pollFirst() != null) dropped.incrementAndGet();
            }
        }
        q.offerLast(l);
        int s = q.size();
        if (s > peak) peak = s;
    }

    int size() { return q.size(); }

    /** 구독자 하나: 초당 rate 건으로 비운다(화면 전송 흉내). */
    void startDrainer(int ratePerSec) {
        Thread t = new Thread(() -> {
            double credit = 0;
            long last = System.nanoTime();
            while (true) {
                try { Thread.sleep(5); } catch (InterruptedException e) { return; }
                long now = System.nanoTime();
                credit = Math.min(credit + (now - last) / 1e9 * ratePerSec, ratePerSec * 0.02);
                last = now;
                while (credit >= 1) {
                    LogLine l = q.pollFirst();
                    if (l == null) { credit = 0; break; }
                    drainedBytes.addAndGet(l.value().length());
                    drained.incrementAndGet();
                    credit -= 1;
                }
            }
        }, "drainer");
        t.setDaemon(true);
        t.start();
    }
}
