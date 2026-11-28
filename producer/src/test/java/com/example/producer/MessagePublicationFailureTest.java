package com.example.producer;

import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class MessagePublicationFailureTest {
    @SuppressWarnings("unchecked")
    @Test
    void returns503ForSynchronousAndAsynchronousPublicationFailures() throws Exception {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var mvc = MockMvcBuilders.standaloneSetup(new MessageController(kafka, "messages")).build();
        when(kafka.send("messages", "hello"))
                .thenThrow(new IllegalStateException("broker unavailable"))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("send failed")));

        mvc.perform(post("/messages").contentType("application/json")
                        .content("{\"message\":\"hello\"}"))
                .andExpect(status().isServiceUnavailable());

        var pending = mvc.perform(post("/messages").contentType("application/json")
                        .content("{\"message\":\"hello\"}"))
                .andExpect(request().asyncStarted()).andReturn();
        mvc.perform(asyncDispatch(pending)).andExpect(status().isServiceUnavailable());
        verify(kafka, times(2)).send("messages", "hello");
    }
}
