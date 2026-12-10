package com.example.consumer;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {
    "spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer",
    "spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer"
})
@EmbeddedKafka(partitions = 1, topics = "messages", bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@ExtendWith(OutputCaptureExtension.class)
@DirtiesContext
class MessageListenerTest {
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void logsMultilinePayloadInOneJsonRecord(CapturedOutput output) throws Exception {
        kafka.send("messages", "Hello from the consumer test\r\nSecond line").get(10, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(output.getOut().lines()
                        .filter(line -> line.contains("\"message\":\"Received message\""))
                        .toList())
                        .singleElement()
                        .satisfies(line -> assertThat(line)
                                .startsWith("{")
                                .endsWith("}")
                                .contains("\"payload\":\"Hello from the consumer test\\r\\nSecond line\"")));
    }
}
