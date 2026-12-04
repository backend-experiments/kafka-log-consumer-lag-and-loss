package exp.q2b;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.util.Map;

/** 이벤트 처리 컨슈머. ack-mode RECORD 에서 처리 방식(K0 · K1 · K2)만 바꾼다. */
@SpringBootApplication
public class Q2bApp {
    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(Q2bApp.class);
        app.setDefaultProperties(Map.of(
                "spring.main.banner-mode", "off",
                "spring.kafka.listener.ack-mode", "record",
                "spring.kafka.consumer.auto-offset-reset", "earliest",
                "spring.kafka.consumer.enable-auto-commit", "false"));
        app.run(args);
    }
}
