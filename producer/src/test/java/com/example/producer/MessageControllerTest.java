package com.example.producer;

import java.time.Duration;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = "messages", bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class MessageControllerTest {
    @Autowired MockMvc mvc;
    @Autowired EmbeddedKafkaBroker broker;

    @Test
    void publishesOneMessageAndReturnsBrokerMetadata() throws Exception {
        var properties = KafkaTestUtils.consumerProps(broker, "test-reader", false);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                properties, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, "messages");
            var pending = mvc.perform(post("/messages").contentType("application/json")
                    .content("{\"message\":\"Hello Kafka\"}"))
                    .andExpect(request().asyncStarted()).andReturn();
            mvc.perform(asyncDispatch(pending))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.topic").value("messages"))
                    .andExpect(jsonPath("$.partition").value(0))
                    .andExpect(jsonPath("$.offset").isNumber());
            var record = KafkaTestUtils.getSingleRecord(consumer, "messages", Duration.ofSeconds(10));
            assertThat(record.value()).isEqualTo("Hello Kafka");
            assertThat(consumer.poll(Duration.ofMillis(500)).count()).isZero();
        }
    }

    @Test
    void rejectsBlankMissingAndOversizedMessages() throws Exception {
        for (String body : new String[] {"{\"message\":\" \"}", "{}",
                "{\"message\":\"" + "a".repeat(10001) + "\"}"}) {
            mvc.perform(post("/messages").contentType("application/json").content(body))
                    .andExpect(status().isBadRequest());
        }
    }
}
