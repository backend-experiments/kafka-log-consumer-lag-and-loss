package exp.consumer;

import exp.common.Args;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 로그 프로듀서(파티션 0 하나).
 * 1) 적체를 만드는 제어 레코드 LONG-0(값 = 적체 건수) 또는 점검용 MARK-0(값 = 관측 시간 ms) 하나
 * 2) 로그 레코드 LOG-seq 를 backlog-rate 로 backlog 건
 * 3) 이어서 로그를 live-rate 로 live-s 초
 * 끝나면 보낸 건수 · 확인받은 건수를 --out 파일에 쓴다.
 */
public class LogProducer {
    public static void main(String[] a) throws Exception {
        Args args = new Args(a);
        String bootstrap = args.str("bootstrap", "localhost:9092");
        String topic = args.req("topic");
        long backlog = args.l("backlog", 0);
        int backlogRate = args.i("backlog-rate", 10_000);
        int liveRate = args.i("live-rate", 1_000);
        int liveS = args.i("live-s", 60);
        boolean mark = args.b("mark", false);
        long markWindowMs = args.l("mark-window-ms", 60_000);
        int payload = args.i("payload", 512);
        String out = args.req("out");

        Map<String, Object> cfg = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.LINGER_MS_CONFIG, 5,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        String filler = "x".repeat(payload);
        AtomicLong acked = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        long seq = 0;
        long t0 = System.currentTimeMillis();
        try (KafkaProducer<String, String> p = new KafkaProducer<>(cfg)) {
            if (mark) p.send(new ProducerRecord<>(topic, 0, "MARK-0", Long.toString(markWindowMs))).get();
            else p.send(new ProducerRecord<>(topic, 0, "LONG-0", Long.toString(backlog))).get();
            log(t0, "special sent");
            seq = phase(p, topic, filler, 0, backlog, backlogRate, acked, failed);
            log(t0, "backlog sent seq=" + seq);
            seq = phase(p, topic, filler, seq, seq + (long) liveRate * liveS, liveRate, acked, failed);
            p.flush();
            log(t0, "live sent seq=" + seq);
        }
        Files.writeString(Path.of(out), "{\"sent\":" + seq + ",\"acked\":" + acked.get() + ",\"failed\":" + failed.get()
                + ",\"backlog\":" + backlog + ",\"durationMs\":" + (System.currentTimeMillis() - t0) + "}\n");
    }

    static long phase(KafkaProducer<String, String> p, String topic, String filler, long from, long to, int rate,
                      AtomicLong acked, AtomicLong failed) throws Exception {
        long start = System.nanoTime();
        long seq = from;
        while (seq < to) {
            long want = Math.min(to, from + (System.nanoTime() - start) / 1_000_000 * rate / 1000);
            while (seq < want) {
                String head = "LOG seq=" + seq + " ts=" + System.currentTimeMillis() + " ";
                String v = head + filler.substring(head.length());
                p.send(new ProducerRecord<>(topic, 0, "LOG-" + seq, v), (md, e) -> {
                    if (e == null) acked.incrementAndGet(); else failed.incrementAndGet();
                });
                seq++;
            }
            Thread.sleep(2);
        }
        return seq;
    }

    static void log(long t0, String s) { System.out.println((System.currentTimeMillis() - t0) + "ms " + s); }
}
