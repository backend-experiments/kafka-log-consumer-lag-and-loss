package exp.q2a;

import com.fasterxml.jackson.databind.ObjectMapper;
import exp.common.Args;
import exp.common.Docker;
import exp.common.Timeline;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.File;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Q2a 한 회차: 발행(초당 rate, duration 초) → t=kill 초에 파티션 0 리더 SIGKILL → t=restart 초에 재기동
 * → 프로듀서 close → ISR 복귀 대기 → 토픽 전체를 처음부터 읽어 키별로 센다.
 * --cost 면 브로커 둘(파티션 0 리더 + 다른 하나)을 내리고 재시도 없는 탐침 프로듀서로 거부를 본다.
 */
public class Q2aRun {
    static final String[] BROKERS = {"kexp-q2a-broker-1", "kexp-q2a-broker-2", "kexp-q2a-broker-3"};

    public static void main(String[] a) throws Exception {
        Args args = new Args(a);
        String bootstrap = args.str("bootstrap", "localhost:19092,localhost:29092,localhost:39092");
        String topic = args.req("topic");
        String acks = args.req("acks");
        boolean idem = args.b("idempotence", false);
        int rate = args.i("rate", 5000);
        int durationS = args.i("duration-s", 60);
        int killS = args.i("kill-s", 20);
        int restartS = args.i("restart-s", 40);
        boolean cost = args.b("cost", false);
        String out = args.req("out");
        new File(out).mkdirs();
        long t0 = System.currentTimeMillis();
        Timeline ev = new Timeline(out + "/events.csv", "t_ms,event,detail", t0);
        Map<String, Object> res = new LinkedHashMap<>();

        Map<String, Object> pc = new HashMap<>();
        pc.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        pc.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pc.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pc.put(ProducerConfig.ACKS_CONFIG, acks);
        pc.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, Boolean.toString(idem));
        res.put("producerExplicit", new TreeMap<>(pc));

        int total = rate * durationS;
        byte[] state = new byte[total]; // 0 미완, 1 확인, 2 오류
        Map<String, AtomicLong> errTypes = new ConcurrentHashMap<>();
        Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        String filler = "v".repeat(100);
        List<String> killed = new ArrayList<>();

        Timeline sec = new Timeline(out + "/per_second.csv", "t_ms,sent,acked,errored", t0);
        AtomicLong ackedN = new AtomicLong(), errN = new AtomicLong();
        List<String> probeLog = Collections.synchronizedList(new ArrayList<>());

        KafkaProducer<String, String> p = new KafkaProducer<>(pc);
        long start = System.nanoTime();
        int sent = 0;
        boolean didKill = false, didRestart = false;
        long lastSec = 0;
        KafkaProducer<String, String> probe = null;
        long lastProbe = 0;
        if (cost) {
            Map<String, Object> qc = new HashMap<>(pc);
            qc.put(ProducerConfig.RETRIES_CONFIG, "0");
            qc.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
            qc.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "5000");
            qc.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "4000");
            probe = new KafkaProducer<>(qc);
        }
        while (sent < total) {
            long el = (System.nanoTime() - start) / 1_000_000;
            if (!didKill && el >= killS * 1000L) {
                didKill = true;
                int leader = leaderOf(admin, topic, 0);
                killed.add(BROKERS[leader - 1]);
                if (cost) for (int b = 1; b <= 3; b++) if (b != leader) { killed.add(BROKERS[b - 1]); break; }
                for (String c : killed) ev.row("kill", c + " " + Docker.run("kill", "--signal", "KILL", c));
                res.put("killedLeaderId", leader);
            }
            if (didKill && !didRestart && el >= restartS * 1000L) {
                didRestart = true;
                for (String c : killed) ev.row("start", c + " " + Docker.run("start", c));
            }
            long want = Math.min(total, el * rate / 1000);
            while (sent < want) {
                final int i = sent;
                p.send(new ProducerRecord<>(topic, String.format("%08d", i), filler), (md, ex) -> {
                    if (ex == null) { state[i] = 1; ackedN.incrementAndGet(); }
                    else {
                        state[i] = 2; errN.incrementAndGet();
                        errTypes.computeIfAbsent(ex.getClass().getSimpleName(), k -> new AtomicLong()).incrementAndGet();
                    }
                });
                sent++;
            }
            if (probe != null && el - lastProbe >= 1000) {
                lastProbe = el;
                final long pt = el;
                probe.send(new ProducerRecord<>(topic + "-probe", "probe", "p"), (md, ex) ->
                        probeLog.add(pt + "," + (ex == null ? "ok" : ex.getClass().getSimpleName())));
            }
            if (el - lastSec >= 1000) { lastSec = el; sec.row(sent, ackedN.get(), errN.get()); }
            Thread.sleep(1);
        }
        ev.row("send_loop_end", sent);
        // 재기동이 발행 끝 뒤로 잡힌 경우
        while (didKill && !didRestart) {
            long el = (System.nanoTime() - start) / 1_000_000;
            if (el >= restartS * 1000L) {
                didRestart = true;
                for (String c : killed) ev.row("start", c + " " + Docker.run("start", c));
            }
            Thread.sleep(50);
        }
        p.close(Duration.ofSeconds(150));
        if (probe != null) probe.close(Duration.ofSeconds(10));
        sec.row(sent, ackedN.get(), errN.get());
        ev.row("producer_closed", "");

        long pending = 0, acked = 0, errored = 0;
        for (byte s : state) { if (s == 0) pending++; else if (s == 1) acked++; else errored++; }
        res.put("attempted", total);
        res.put("acked", acked);
        res.put("errored", errored);
        res.put("pendingAfterClose", pending);
        res.put("errorTypes", errTypes);
        if (cost) res.put("probe", new ArrayList<>(probeLog));

        // ISR 복귀 대기
        long w0 = System.currentTimeMillis();
        while (System.currentTimeMillis() - w0 < 180_000) {
            boolean full = true;
            for (TopicPartitionInfo pi : describe(admin, topic).partitions()) if (pi.isr().size() < 3) full = false;
            if (full) break;
            Thread.sleep(1000);
        }
        res.put("isrWaitMs", System.currentTimeMillis() - w0);
        ev.row("isr_full_or_timeout", System.currentTimeMillis() - w0);

        // 독립 검증: 토픽 전체를 처음부터
        int[] count = new int[total];
        long foreign = 0;
        Map<String, Object> cc = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(cc)) {
            List<TopicPartition> tps = new ArrayList<>();
            for (TopicPartitionInfo pi : describe(admin, topic).partitions()) tps.add(new TopicPartition(topic, pi.partition()));
            c.assign(tps);
            c.seekToBeginning(tps);
            Map<TopicPartition, Long> end = c.endOffsets(tps);
            res.put("endOffsets", end.toString());
            while (true) {
                boolean done = true;
                for (TopicPartition tp : tps) if (c.position(tp) < end.get(tp)) done = false;
                if (done) break;
                for (ConsumerRecord<String, String> r : c.poll(Duration.ofSeconds(1))) {
                    int k = Integer.parseInt(r.key());
                    if (k < total) count[k]++; else foreign++;
                }
            }
        }
        long found = 0, dupKeys = 0, dupExtra = 0, ackedLost = 0, attemptLost = 0, errButPresent = 0;
        for (int i = 0; i < total; i++) {
            if (count[i] > 0) found++;
            if (count[i] > 1) { dupKeys++; dupExtra += count[i] - 1; }
            if (count[i] == 0) attemptLost++;
            if (state[i] == 1 && count[i] == 0) ackedLost++;
            if (state[i] == 2 && count[i] > 0) errButPresent++;
        }
        res.put("foundUnique", found);
        res.put("ackedLost", ackedLost);
        res.put("attemptLost", attemptLost);
        res.put("dupKeys", dupKeys);
        res.put("dupExtraRecords", dupExtra);
        res.put("erroredButPresent", errButPresent);
        res.put("killed", killed);
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(new File(out, "result.json"), res);
        ev.close(); sec.close(); admin.close();
        System.out.println("Q2A " + res);
        System.exit(0);
    }

    static TopicDescription describe(Admin admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(10, TimeUnit.SECONDS).get(topic);
    }

    static int leaderOf(Admin admin, String topic, int partition) throws Exception {
        return describe(admin, topic).partitions().stream().filter(x -> x.partition() == partition).findFirst().orElseThrow().leader().id();
    }
}
