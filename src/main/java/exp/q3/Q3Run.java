package exp.q3;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import exp.common.Args;
import exp.common.Docker;
import exp.common.Timeline;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Q3 한 회차: ES 싱크 커넥터 생성 → 초당 rate 건 발행(produce-s 초) → t=pause 초에 ES docker pause,
 * stop-s 초 뒤 unpause → (E0) 재개 뒤 watch 초 관찰 후 태스크 재시작 → 따라잡기 → ES 문서를 키별로 센다.
 */
public class Q3Run {
    static final ObjectMapper M = new ObjectMapper();
    static final HttpClient H = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    public static void main(String[] a) throws Exception {
        Args args = new Args(a);
        String topic = args.req("topic");
        String mode = args.req("mode");
        String out = args.req("out");
        String connect = args.str("connect", "http://localhost:8083");
        String es = args.str("es", "http://localhost:9200");
        String esContainer = args.str("es-container", "kexp-q3-es");
        String bootstrap = args.str("bootstrap", "localhost:9092");
        int rate = args.i("rate", 500);
        int produceS = args.i("produce-s", 150);
        int pauseS = args.i("pause-s", 30);
        int stopS = args.i("stop-s", 60);
        int watchS = args.i("watch-s", 300);
        new File(out).mkdirs();
        String name = "es-sink-" + topic;
        long t0 = System.currentTimeMillis();
        Timeline ev = new Timeline(out + "/events.csv", "t_ms,event,detail", t0);
        Timeline tl = new Timeline(out + "/timeline.csv", "t_ms,task_state,lag,produced,es_count", t0);
        Map<String, Object> res = new LinkedHashMap<>();

        Map<String, String> cfg = new LinkedHashMap<>();
        cfg.put("connector.class", "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector");
        cfg.put("tasks.max", "1");
        cfg.put("topics", topic);
        cfg.put("connection.url", "http://kexp-q3-es:9200");
        cfg.put("key.ignore", "true");
        cfg.put("schema.ignore", "true");
        cfg.put("key.converter", "org.apache.kafka.connect.storage.StringConverter");
        cfg.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        cfg.put("value.converter.schemas.enable", "false");
        if ("E1".equals(mode)) {
            cfg.put("max.retries", args.str("max-retries", "12"));
            cfg.put("retry.backoff.ms", "100");
        }
        res.put("connectorConfig", cfg);
        String put = http("PUT", connect + "/connectors/" + name + "/config", M.writeValueAsString(cfg));
        ev.row("connector_put", put.length() > 200 ? put.substring(0, 200).replace(',', ';') : put.replace(',', ';'));
        for (int i = 0; i < 60 && !"RUNNING".equals(taskState(connect, name)); i++) Thread.sleep(1000);
        ev.row("task_state", taskState(connect, name));
        res.put("effectiveConfig", M.readTree(http("GET", connect + "/connectors/" + name, null)));

        AtomicLong produced = new AtomicLong();
        AtomicBoolean producing = new AtomicBoolean(true);
        int total = rate * produceS;
        Thread prod = new Thread(() -> {
            try (KafkaProducer<String, String> p = new KafkaProducer<>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()))) {
                long s = System.nanoTime();
                int sent = 0;
                while (sent < total) {
                    long want = Math.min(total, (System.nanoTime() - s) / 1_000_000 * rate / 1000);
                    while (sent < want) {
                        String k = String.format("%06d", sent);
                        p.send(new ProducerRecord<>(topic, 0, k, "{\"k\":\"" + k + "\",\"msg\":\"log line " + k + "\"}"));
                        sent++;
                    }
                    produced.set(sent);
                    Thread.sleep(5);
                }
                p.flush();
            } catch (Exception e) { throw new RuntimeException(e); }
            producing.set(false);
        });

        Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        TopicPartition tp = new TopicPartition(topic, 0);
        long start = System.currentTimeMillis();
        prod.start();
        boolean paused = false, resumed = false, restarted = false;
        long resumeAt = 0, firstFailedAt = -1, lagPeak = 0, lagZeroAfterResume = -1, recoveredByItselfAt = -1;
        String lastState = "";
        while (true) {
            long el = System.currentTimeMillis() - start;
            if (!paused && el >= pauseS * 1000L) { paused = true; ev.row("es_pause", Docker.run("pause", esContainer)); }
            if (paused && !resumed && el >= (pauseS + stopS) * 1000L) {
                resumed = true; resumeAt = el; ev.row("es_unpause", Docker.run("unpause", esContainer));
            }
            String st = taskState(connect, name);
            long lag = lag(admin, topic, tp);
            if (lag > lagPeak) lagPeak = lag;
            if (!st.equals(lastState)) { ev.row("task_state", st); lastState = st; }
            if (st.equals("FAILED") && firstFailedAt < 0) firstFailedAt = el;
            if (resumed && firstFailedAt >= 0 && !restarted && st.equals("RUNNING") && recoveredByItselfAt < 0) recoveredByItselfAt = el;
            long cnt = resumed || !paused ? esCount(es, topic) : -2;
            tl.row(st, lag, produced.get(), cnt);
            if ("E0".equals(mode) && resumed && !restarted && st.equals("FAILED") && el - resumeAt >= watchS * 1000L) {
                restarted = true;
                ev.row("task_restart", http("POST", connect + "/connectors/" + name + "/tasks/0/restart", "").replace(',', ';'));
            }
            boolean waitingRestart = "E0".equals(mode) && firstFailedAt >= 0 && !restarted && recoveredByItselfAt < 0;
            if (resumed && !producing.get() && !waitingRestart && lag == 0 && cnt >= total) {
                if (lagZeroAfterResume < 0) lagZeroAfterResume = el;
                break;
            }
            if (el > 1_200_000) { ev.row("timeout", ""); break; }
            Thread.sleep(1000);
        }
        res.put("mode", mode);
        res.put("produced", total);
        res.put("firstFailedMsAfterPause", firstFailedAt < 0 ? -1 : firstFailedAt - pauseS * 1000L);
        res.put("recoveredByItselfMsAfterResume", recoveredByItselfAt < 0 ? -1 : recoveredByItselfAt - resumeAt);
        res.put("manualRestart", restarted);
        res.put("lagPeak", lagPeak);
        res.put("doneMsAfterResume", lagZeroAfterResume < 0 ? -1 : lagZeroAfterResume - resumeAt);
        res.put("taskTrace", trace(connect, name));

        // 검증: ES 의 모든 문서를 키별로
        http("POST", es + "/" + topic + "/_refresh", "");
        int[] c = new int[total];
        long docs = 0, foreign = 0;
        JsonNode r = M.readTree(http("POST", es + "/" + topic + "/_search?scroll=1m",
                "{\"size\":5000,\"_source\":[\"k\"],\"query\":{\"match_all\":{}}}"));
        while (true) {
            JsonNode hits = r.path("hits").path("hits");
            if (hits.size() == 0) break;
            for (JsonNode h : hits) {
                docs++;
                int k = Integer.parseInt(h.path("_source").path("k").asText());
                if (k < total) c[k]++; else foreign++;
            }
            r = M.readTree(http("POST", es + "/_search/scroll", "{\"scroll\":\"1m\",\"scroll_id\":\"" + r.path("_scroll_id").asText() + "\"}"));
        }
        long lost = 0, dup = 0;
        for (int x : c) { if (x == 0) lost++; if (x > 1) dup++; }
        res.put("esDocs", docs);
        res.put("lost", lost);
        res.put("dupKeys", dup);
        M.writerWithDefaultPrettyPrinter().writeValue(new File(out, "result.json"), res);
        http("DELETE", connect + "/connectors/" + name, null);
        ev.close(); tl.close(); admin.close();
        System.out.println("Q3 " + res.get("mode") + " lost=" + lost + " dup=" + dup + " docs=" + docs);
        System.exit(0);
    }

    static String trace(String connect, String name) {
        try {
            JsonNode s = M.readTree(http("GET", connect + "/connectors/" + name + "/status", null));
            String t = s.path("tasks").path(0).path("trace").asText("");
            return t.length() > 1500 ? t.substring(0, 1500) : t;
        } catch (Exception e) { return "?"; }
    }

    static String taskState(String connect, String name) {
        try {
            JsonNode s = M.readTree(http("GET", connect + "/connectors/" + name + "/status", null));
            return s.path("tasks").path(0).path("state").asText("NONE");
        } catch (Exception e) { return "ERR"; }
    }

    static long lag(Admin admin, String topic, TopicPartition tp) {
        try {
            OffsetAndMetadata om = admin.listConsumerGroupOffsets("connect-es-sink-" + topic).partitionsToOffsetAndMetadata().get().get(tp);
            long end = admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get().get(tp).offset();
            return end - (om == null ? 0 : om.offset());
        } catch (Exception e) { return -1; }
    }

    static long esCount(String es, String index) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(es + "/" + index + "/_count")).timeout(Duration.ofSeconds(1)).GET().build();
            return M.readTree(H.send(req, HttpResponse.BodyHandlers.ofString()).body()).path("count").asLong(-1);
        } catch (Exception e) { return -1; }
    }

    static String http(String method, String url, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json");
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return H.send(b.build(), HttpResponse.BodyHandlers.ofString()).body();
    }
}
