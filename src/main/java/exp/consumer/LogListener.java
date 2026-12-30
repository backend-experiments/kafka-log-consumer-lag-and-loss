package exp.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import exp.common.Heap;
import exp.common.Timeline;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.io.File;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 파티션 하나를 스레드 하나가 소비한다.
 * LONG: 값 = 프로듀서가 보낼 적체 건수. 토픽 끝이 그만큼 쌓일 때까지 리스너를 멈춘다(적체 생성 장치).
 * MARK: 값 = 관측 시간 ms. 멈추지 않고 시간이 지나면 c1 을 기록한다(측정 도구 점검).
 * LOG : 출력 버퍼에 넣는다.
 * 체크포인트 c0 막힘 직전, c1 막힘 끝, c2 랙이 lag-zero 이하가 된 순간(버퍼 피크), c3 버퍼가 빈 순간.
 */
@Component
public class LogListener {
    @Value("${app.topic}") String topic;
    @Value("${app.out}") String outRoot;
    @Value("${app.drain-rate:2000}") int drainRate;
    @Value("${app.lag-zero:200}") long lagZero;
    @Value("${app.buffer-empty:50}") int bufferEmpty;
    @Value("${spring.kafka.bootstrap-servers}") String bootstrap;

    private OutputBuffer buffer;
    private Admin admin;
    private Timeline timeline;
    private File out;
    private final long t0 = System.currentTimeMillis();
    private volatile long nextOffset = -1;
    private volatile long consumed;
    private final Map<String, Object> result = new LinkedHashMap<>();
    /** 0 대기, 1 막힘(또는 관측 창), 2 따라잡기, 3 버퍼 비우기, 4 끝 */
    private volatile int phase = 0;
    private volatile long blockEndAt;

    @PostConstruct
    void init() {
        String host = System.getenv().getOrDefault("HOSTNAME", "local");
        out = new File(outRoot, host + "-" + t0);
        out.mkdirs();
        Ledger ledger = new Ledger(new File(out, "ledger.bin"));
        this.ledger = ledger;
        buffer = new OutputBuffer(ledger);
        buffer.startDrainer(drainRate);
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        timeline = new Timeline(new File(out, "status.csv").getPath(),
                "t_ms,phase,lag,buffer_len,heap_used,heap_committed,drained,consumed", t0);
        result.put("topic", topic);
        result.put("t0", t0);
        result.put("maxHeap", Runtime.getRuntime().maxMemory());
        result.put("gc", ManagementFactory.getGarbageCollectorMXBeans().stream()
                .map(GarbageCollectorMXBean::getName).collect(Collectors.joining("+")));
        result.put("jvmArgs", ManagementFactory.getRuntimeMXBean().getInputArguments());
        writeResult();
        Thread m = new Thread(this::monitor, "monitor");
        m.setDaemon(true);
        m.start();
    }

    private Ledger ledger;

    @KafkaListener(id = "logc", topics = "${app.topic}", groupId = "${app.topic}-g", concurrency = "1")
    public void on(ConsumerRecord<String, String> r) throws Exception {
        String key = r.key();
        if (key.startsWith("LOG-")) {
            long seq = Long.parseLong(key.substring(4));
            buffer.add(new LogLine(seq, key, r.value(), r.partition(), r.offset(), r.timestamp()));
            ledger.consumed(seq);
            consumed++;
        } else if (key.startsWith("LONG-")) {
            long target = Long.parseLong(r.value());
            checkpoint("c0");
            phase = 1;
            long until = r.offset() + 1 + target;
            while (endOffset() < until) Thread.sleep(200);
            checkpoint("c1");
            result.put("lagAtC1", endOffset() - (r.offset() + 1));
            blockEndAt = System.currentTimeMillis();
            phase = 2;
        } else if (key.startsWith("MARK-")) {
            long windowMs = Long.parseLong(r.value());
            checkpoint("c0");
            phase = 1;
            result.put("markWindowMs", windowMs);
            new Thread(() -> {
                try { Thread.sleep(windowMs); } catch (InterruptedException ignored) {}
                checkpoint("c1");
                result.put("lagAtC1", lag());
                blockEndAt = System.currentTimeMillis();
                phase = 2;
            }).start();
        }
        nextOffset = r.offset() + 1;
    }

    private synchronized void checkpoint(String name) {
        long live = Heap.liveAfterGc();
        result.put(name + "_heap", live);
        result.put(name + "_t_ms", System.currentTimeMillis() - t0);
        result.put(name + "_buffer", buffer.size());
        result.put(name + "_consumed", consumed);
        result.put(name + "_drained", buffer.drained.get());
        writeResult();
    }

    private long endOffset() {
        try {
            TopicPartition tp = new TopicPartition(topic, 0);
            return admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get().get(tp).offset();
        } catch (Exception e) {
            return -1;
        }
    }

    private long lag() {
        long end = endOffset();
        if (end < 0 || nextOffset < 0) return -1;
        return end - nextOffset;
    }

    private void monitor() {
        long lastRow = 0;
        while (true) {
            try {
                Thread.sleep(100);
                long lag = lag();
                int p = phase;
                if (p == 2 && lag >= 0 && lag <= lagZero) {
                    result.put("catchupMs", System.currentTimeMillis() - blockEndAt);
                    result.put("bufferPeakBeforeC2", buffer.peak);
                    checkpoint("c2");
                    phase = 3;
                } else if (p == 3 && buffer.size() <= bufferEmpty) {
                    checkpoint("c3");
                    result.put("bufferPeak", buffer.peak);
                    result.put("done", true);
                    writeResult();
                    phase = 4;
                }
                long now = System.currentTimeMillis();
                if (now - lastRow >= 1000) {
                    lastRow = now;
                    Runtime rt = Runtime.getRuntime();
                    timeline.row(phase, lag, buffer.size(), rt.totalMemory() - rt.freeMemory(), rt.totalMemory(),
                            buffer.drained.get(), consumed);
                }
            } catch (InterruptedException e) {
                return;
            } catch (Throwable t) {
                System.out.println("monitor error " + t);
            }
        }
    }

    private synchronized void writeResult() {
        try {
            new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(new File(out, "result.json"), result);
        } catch (Throwable e) {
            System.out.println("result write error " + e);
        }
    }
}
