package com.example.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageListener {
    @KafkaListener(topics = "${app.kafka.topic}")
    public void consume(String message) {
        System.out.println("Received message: " + message);
    }
}
