package academy.starci.reliability;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Boot entry point — reliability-consumer (Java variant).
 * (EN: Entry point for the idempotent consumer Spring Boot application.)
 */
@SpringBootApplication
public class ReliabilityConsumerApplication {
    public static void main(String[] args) {
        SpringApplication.run(ReliabilityConsumerApplication.class, args);
    }
}
