package exp.consumer;

import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.atomic.AtomicLong;

/** 출력 버퍼. 상한 없음. 스레드 하나가 초당 rate 건으로 꺼내 전송 건수로 센다(실제 외부 전송은 없다). */
public class OutputBuffer {
    private final LinkedBlockingDeque<LogLine> q = new LinkedBlockingDeque<>();
    final AtomicLong drained = new AtomicLong();
    volatile int peak;
    private final Ledger ledger;

    OutputBuffer(Ledger ledger) { this.ledger = ledger; }

    void add(LogLine l) {
        q.offerLast(l);
        int s = q.size();
        if (s > peak) peak = s;
    }

    int size() { return q.size(); }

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
                    drained.incrementAndGet();
                    ledger.drained(l.seq());
                    credit -= 1;
                }
            }
        }, "drainer");
        t.setDaemon(true);
        t.start();
    }
}
