package exp.q2b;

import exp.common.Args;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;

/** Q2b 입력: 처리 ID 0..n-1 을 키로 n 건 발행(acks all). */
public class Q2bSeed {
    public static void main(String[] a) throws Exception {
        Args args = new Args(a);
        int n = args.i("n", 3000);
        try (KafkaProducer<String, String> p = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, args.str("bootstrap", "localhost:9092"),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()))) {
            for (int i = 0; i < n; i++) p.send(new ProducerRecord<>(args.req("topic"), String.format("%05d", i), "deploy-event " + i));
            p.flush();
        }
        System.out.println("seeded " + n);
    }
}
