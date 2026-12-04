package exp.q1;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 실시간 로그 조회 앱 흉내. 토픽 하나에서 BUILD · APPLOG · LOADING 을 소비하고,
 * APPLOG 는 출력 버퍼에 넣어 구독자 하나가 초당 2,000건으로 비운다.
 */
@SpringBootApplication
public class Q1App {
    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(Q1App.class);
        app.setDefaultProperties(java.util.Map.of(
                "spring.main.banner-mode", "off",
                "spring.kafka.consumer.auto-offset-reset", "earliest",
                "spring.kafka.consumer.key-deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                "spring.kafka.consumer.value-deserializer", "org.apache.kafka.common.serialization.StringDeserializer"));
        app.run(args);
    }
}
