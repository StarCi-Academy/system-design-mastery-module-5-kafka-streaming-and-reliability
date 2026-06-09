package academy.starci.reliability;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Boot entry point — reliability ingest-api (Java variant).
 * (EN: Entry point for the ingest-api Spring Boot application.)
 */
@SpringBootApplication
public class IngestApiApplication {
    public static void main(String[] args) {
        SpringApplication.run(IngestApiApplication.class, args);
    }
}
