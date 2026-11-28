package com.example.producer;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.concurrent.CompletableFuture;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/messages")
public class MessageController {
    private final KafkaTemplate<String, String> kafka;
    private final String topic;

    public MessageController(KafkaTemplate<String, String> kafka,
                             @Value("${app.kafka.topic}") String topic) {
        this.kafka = kafka;
        this.topic = topic;
    }

    @PostMapping
    public CompletableFuture<PublishedMessage> publish(@Valid @RequestBody MessageRequest request) {
        try {
            return kafka.send(topic, request.message()).handle((result, failure) -> {
                if (failure != null) {
                    throw unavailable(failure);
                }
                var metadata = result.getRecordMetadata();
                return new PublishedMessage(metadata.topic(), metadata.partition(), metadata.offset());
            });
        } catch (Exception failure) {
            throw unavailable(failure);
        }
    }

    private ResponseStatusException unavailable(Throwable cause) {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka publication failed", cause);
    }

    public record MessageRequest(@NotBlank @Size(max = 10000) String message) {}
    public record PublishedMessage(String topic, int partition, long offset) {}
}
