package exp.q1;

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
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.io.File;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class Q1Listener implements ConsumerSeekAware {
    @Value("${q1.topic}") String topic;
    @Value("${q1.partitions}") int partitions;
    @Value("${q1.buffer-cap:0}") int bufferCap;
    @Value("${q1.out}") String out;
    @Value("${q1.drain-rate:2000}") int drainRate;
    @Value("${q1.lag-zero:200}") long lagZero;
    @Value("${q1.buffer-empty:50}") int bufferEmpty;
    @Value("${spring.kafka.bootstrap-servers}") String bootstrap;

    private OutputBuffer buffer;
    private Admin admin;
    private Timeline timeline;
    private final long t0 = System.currentTimeMillis();
    private final Map<Integer, Long> next = new ConcurrentHashMap<>();
    private final AtomicInteger assigned = new AtomicInteger();
    private final AtomicLong applogConsumed = new AtomicLong();
    private final AtomicLong loadingConsumed = new AtomicLong();
    private final Map<String, Object> result = new LinkedHashMap<>();

    /** 0 대기, 1 블록 중, 2 따라잡기(랙 0 대기), 3 버퍼 비우기 대기, 4 끝 */
    private volatile int phase = 0;
    private volatile long maxLagInBlock = 0;
    private volatile long blockEndAt;

    private int applogPartition() { return partitions == 1 ? 0 : 1; }

    @PostConstruct
    void init() {
        new File(out).mkdirs();
        buffer = new OutputBuffer(bufferCap);
        buffer.startDrainer(drainRate);
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        timeline = new Timeline(out + "/timeline.csv",
                "t_ms,phase,applog_lag,buffer_len,heap_used_bytes,dropped,drained,applog_consumed", t0);
        result.put("topic", topic);
        result.put("partitions", partitions);
        result.put("bufferCap", bufferCap);
        result.put("maxHeap", Runtime.getRuntime().maxMemory());
        Thread m = new Thread(this::monitor, "monitor");
        m.setDaemon(true);
        m.start();
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> a, ConsumerSeekCallback cb) {
        if (assigned.addAndGet(a.size()) >= partitions) {
            try { Files.writeString(new File(out, "ready").toPath(), "ready"); } catch (Exception ignored) {}
        }
    }

    @KafkaListener(id = "q1", topics = "${q1.topic}", groupId = "${q1.topic}-g", concurrency = "${q1.concurrency}")
    public void on(ConsumerRecord<String, String> r) throws Exception {
        String key = r.key();
        if (key.startsWith("APPLOG")) {
            buffer.add(new LogLine(key, r.value(), r.partition(), r.offset(), r.timestamp()));
            applogConsumed.incrementAndGet();
        } else if (key.startsWith("LOADING")) {
            loadingConsumed.incrementAndGet();
        } else if (key.startsWith("BUILD")) {
            long blockMs = Long.parseLong(r.value());
            checkpoint("c0");
            phase = 1;
            result.put("blockMs", blockMs);
            Thread.sleep(blockMs);
            checkpoint("c1");
            result.put("lagAtC1", lag());
            blockEndAt = System.currentTimeMillis();
            phase = 2;
        } else if (key.startsWith("MARK")) {
            long windowMs = Long.parseLong(r.value());
            checkpoint("c0");
            phase = 1;
            result.put("blockMs", 0);
            result.put("markWindowMs", windowMs);
            new Thread(() -> {
                try { Thread.sleep(windowMs); } catch (InterruptedException ignored) {}
                checkpoint("c1");
                result.put("lagAtC1", lag());
                blockEndAt = System.currentTimeMillis();
                phase = 2;
            }).start();
        }
        next.put(r.partition(), r.offset() + 1);
    }

    private synchronized void checkpoint(String name) {
        long live = Heap.liveAfterGc();
        result.put(name + "_heap", live);
        result.put(name + "_t_ms", System.currentTimeMillis() - t0);
        result.put(name + "_buffer", buffer.size());
        result.put(name + "_dropped", buffer.dropped.get());
    }

    private long lag() {
        try {
            TopicPartition tp = new TopicPartition(topic, applogPartition());
            long end = admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get().get(tp).offset();
            return end - next.getOrDefault(applogPartition(), 0L);
        } catch (Exception e) {
            return -1;
        }
    }

    private void monitor() {
        long lastRow = 0;
        while (true) {
            try { Thread.sleep(100); } catch (InterruptedException e) { return; }
            long lag = lag();
            int p = phase;
            if (p == 1 && lag > maxLagInBlock) maxLagInBlock = lag;
            if (p == 2 && lag >= 0 && lag <= lagZero) {
                result.put("catchupMs", System.currentTimeMillis() - blockEndAt);
                result.put("bufferPeakBeforeC2", buffer.peak);
                checkpoint("c2");
                phase = 3;
            } else if (p == 3 && buffer.size() <= bufferEmpty) {
                checkpoint("c3");
                phase = 4;
                finish();
                return;
            }
            long now = System.currentTimeMillis();
            if (now - lastRow >= 1000) {
                lastRow = now;
                timeline.row(phase, lag, buffer.size(), Heap.usedNow(), buffer.dropped.get(), buffer.drained.get(), applogConsumed.get());
            }
        }
    }

    private void finish() {
        result.put("maxApplogLagInBlock", maxLagInBlock);
        result.put("bufferPeak", buffer.peak);
        result.put("droppedTotal", buffer.dropped.get());
        result.put("drainedTotal", buffer.drained.get());
        result.put("applogConsumed", applogConsumed.get());
        result.put("loadingConsumed", loadingConsumed.get());
        try {
            new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(new File(out, "result.json"), result);
        } catch (Exception e) {
            e.printStackTrace();
        }
        timeline.close();
        System.out.println("Q1 DONE");
        System.exit(0);
    }
}
