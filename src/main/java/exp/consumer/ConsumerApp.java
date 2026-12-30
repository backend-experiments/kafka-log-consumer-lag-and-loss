package exp.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 로그 컨슈머. 토픽 하나에서 적체를 만드는 제어 레코드(LONG)와 로그 레코드(LOG)를 소비하고,
 * 로그 레코드는 출력 버퍼에 넣어 스레드 하나가 초당 2,000건으로 전송 처리한다.
 */
@SpringBootApplication
public class ConsumerApp {
    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(ConsumerApp.class);
        app.setDefaultProperties(java.util.Map.of(
                "spring.main.banner-mode", "off",
                "spring.kafka.consumer.auto-offset-reset", "earliest",
                "spring.kafka.consumer.key-deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                "spring.kafka.consumer.value-deserializer", "org.apache.kafka.common.serialization.StringDeserializer"));
        app.run(args);
    }
}
