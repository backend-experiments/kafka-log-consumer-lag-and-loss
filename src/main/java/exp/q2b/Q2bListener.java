package exp.q2b;

import exp.common.Timeline;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class Q2bListener implements ConsumerSeekAware {
    @Value("${q2b.topic}") String topic;
    @Value("${q2b.mode}") String mode;           // K0 K1 K2
    @Value("${q2b.out}") String out;
    @Value("${q2b.process-ms:200}") long processMs;
    @Value("${q2b.exit-when-idle:false}") boolean exitWhenIdle;
    @Value("${spring.kafka.bootstrap-servers}") String bootstrap;

    private final long t0 = System.currentTimeMillis();
    private final long pid = ProcessHandle.current().pid();
    private ThreadPoolExecutor executor;
    private FileOutputStream processed;
    private Timeline events;
    private Admin admin;
    private final Set<String> done = ConcurrentHashMap.newKeySet();
    private final AtomicLong received = new AtomicLong(), processedN = new AtomicLong(), skipped = new AtomicLong();
    private final AtomicInteger inFlight = new AtomicInteger();
    private volatile long lastReceive = System.currentTimeMillis();

    @PostConstruct
    void init() throws Exception {
        new File(out).mkdirs();
        File pf = new File(out, "processed.csv");
        if ("K2".equals(mode) && pf.exists()) {
            for (String line : Files.readAllLines(pf.toPath())) if (!line.isBlank()) done.add(line.split(",")[0]);
        }
        processed = new FileOutputStream(pf, true);
        executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(1);
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        events = new Timeline(out + "/status-" + pid + ".csv",
                "t_ms,pid,received,processed,skipped,executor_queue,in_flight,committed,end", t0);
        Thread m = new Thread(this::monitor, "monitor");
        m.setDaemon(true);
        m.start();
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> a, ConsumerSeekCallback cb) {
        try { Files.writeString(new File(out, "ready-" + pid).toPath(), "ready"); } catch (Exception ignored) {}
    }

    @KafkaListener(id = "q2b", topics = "${q2b.topic}", groupId = "${q2b.topic}-g")
    public void on(ConsumerRecord<String, String> r) throws Exception {
        received.incrementAndGet();
        lastReceive = System.currentTimeMillis();
        switch (mode) {
            case "K0" -> executor.submit(() -> { try { process(r); } catch (Exception e) { throw new RuntimeException(e); } });
            case "K1" -> process(r);
            case "K2" -> {
                if (done.contains(r.key())) { skipped.incrementAndGet(); return; }
                process(r);
            }
            default -> throw new IllegalStateException(mode);
        }
    }

    private void process(ConsumerRecord<String, String> r) throws Exception {
        inFlight.incrementAndGet();
        try {
            Thread.sleep(processMs);
            String line = r.key() + "," + r.offset() + "," + pid + "," + (System.currentTimeMillis() - t0) + "\n";
            synchronized (this) { processed.write(line.getBytes(StandardCharsets.UTF_8)); processed.flush(); }
            done.add(r.key());
            processedN.incrementAndGet();
        } finally {
            inFlight.decrementAndGet();
        }
    }

    private void monitor() {
        TopicPartition tp = new TopicPartition(topic, 0);
        while (true) {
            try { Thread.sleep(500); } catch (InterruptedException e) { return; }
            long committed = -1, end = -1;
            try {
                OffsetAndMetadata om = admin.listConsumerGroupOffsets(topic + "-g").partitionsToOffsetAndMetadata().get().get(tp);
                committed = om == null ? 0 : om.offset();
                end = admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get().get(tp).offset();
            } catch (Exception ignored) {}
            events.row(pid, received.get(), processedN.get(), skipped.get(), executor.getQueue().size(), inFlight.get(), committed, end);
            if (exitWhenIdle && committed >= 0 && committed == end && executor.getQueue().isEmpty() && inFlight.get() == 0
                    && System.currentTimeMillis() - lastReceive > 10_000) {
                events.close();
                System.out.println("Q2B IDLE EXIT");
                System.exit(0);
            }
        }
    }
}
