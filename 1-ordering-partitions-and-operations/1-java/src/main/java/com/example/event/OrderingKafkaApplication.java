package com.example.event;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Entry point for the ordering-kafka Spring Boot application.
 * Enables both the HTTP producer endpoint and the Kafka consumer listener.
 * @EnableAsync is not required here but kept for future async event publishing.
 */
@SpringBootApplication
public class OrderingKafkaApplication {

    /** Bootstraps the Spring application context. */
    public static void main(String[] args) {
        SpringApplication.run(OrderingKafkaApplication.class, args);
    }
}
