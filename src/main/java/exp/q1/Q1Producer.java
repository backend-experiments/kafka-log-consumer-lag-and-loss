package exp.q1;

import exp.common.Args;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;

/**
 * 로그 발행기. APPLOG 초당 1,000건(512B), LOADING 초당 10건,
 * 워밍업 뒤 BUILD(값 = 블록 ms) 또는 기준 회차용 MARK(값 = 관측 창 ms) 하나.
 * 파티션 3 이면 BUILD→0, APPLOG→1, LOADING→2 로 종류별로 보낸다. 죽일 때까지 돈다.
 */
public class Q1Producer {
    public static void main(String[] a) throws Exception {
        Args args = new Args(a);
        String bootstrap = args.str("bootstrap", "localhost:9092");
        String topic = args.req("topic");
        int partitions = args.i("partitions", 1);
        long warmupMs = args.l("warmup-ms", 30_000);
        long blockMs = args.l("block-ms", 0);
        boolean mark = args.b("mark", false);
        int rate = args.i("rate", 1000);
        int payload = args.i("payload", 512);

        Map<String, Object> cfg = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        String filler = "x".repeat(payload);
        try (KafkaProducer<String, String> p = new KafkaProducer<>(cfg)) {
            long start = System.nanoTime();
            long sentApplog = 0, sentLoading = 0;
            boolean special = false;
            while (true) {
                long elapsedMs = (System.nanoTime() - start) / 1_000_000;
                long wantApplog = elapsedMs * rate / 1000;
                while (sentApplog < wantApplog) {
                    String head = "APPLOG seq=" + sentApplog + " ts=" + System.currentTimeMillis() + " ";
                    String v = head + filler.substring(head.length());
                    p.send(rec(topic, partitions, 1, "APPLOG-" + sentApplog, v));
                    sentApplog++;
                }
                long wantLoading = elapsedMs / 100;
                while (sentLoading < wantLoading) {
                    p.send(rec(topic, partitions, 2, "LOADING-" + sentLoading, "loading " + sentLoading));
                    sentLoading++;
                }
                if (!special && elapsedMs >= warmupMs) {
                    special = true;
                    if (mark) p.send(rec(topic, partitions, 0, "MARK-0", Long.toString(args.l("mark-window-ms", 60_000))));
                    else p.send(rec(topic, partitions, 0, "BUILD-0", Long.toString(blockMs)));
                    System.out.println("special sent at " + elapsedMs + "ms applog=" + sentApplog);
                }
                Thread.sleep(2);
            }
        }
    }

    private static ProducerRecord<String, String> rec(String topic, int partitions, int typePartition, String k, String v) {
        return new ProducerRecord<>(topic, partitions == 1 ? 0 : typePartition, k, v);
    }
}
