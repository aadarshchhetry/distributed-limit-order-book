package com.example.demo.service;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class OrderConsumer {

    @KafkaListener(topics = "orders", groupId = "shipping-service-group")
    public void listen(List<String> messages) {
        long startTime = System.currentTimeMillis();

        // This shows how many messages Kafka grouped into one 'poll'
        System.out.printf("[Batch] Thread: %s | Received %d messages%n",
                Thread.currentThread().getName(),
                messages.size()
        );

        // MASTER MOVE: Process the batch
        // If you're using JPA, use repository.saveAll(entities) here!

        long duration = System.currentTimeMillis() - startTime;
        System.out.println("Batch processed in: " + duration + "ms");
    }
}
