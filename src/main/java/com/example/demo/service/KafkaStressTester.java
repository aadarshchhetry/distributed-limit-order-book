package com.example.demo.service;

import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class KafkaStressTester implements CommandLineRunner {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaStressTester(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void run(String... args) throws Exception {
        System.out.println("Starting Stress Test...");

        for (long i = 0; i < 100000000; i++) {
            String message = "Order-Number-" + i;

            // Sending messages asynchronously
            kafkaTemplate.send("orders", message)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            // Success log (optional, can be noisy)
                        } else {
                            System.err.println("Failed to send: " + ex.getMessage());
                        }
                    });
        }

        System.out.println("1000 messages sent to the buffer!");
    }
}