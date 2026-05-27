package com.example.shortvideo.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class UserTagEventKafkaPublisher {
    private static final Logger log = LoggerFactory.getLogger(UserTagEventKafkaPublisher.class);

    private final ObjectMapper objectMapper;
    private final boolean enabled;
    private final String topic;
    private final KafkaProducer<String, String> producer;
    private final ExecutorService executor;

    public UserTagEventKafkaPublisher(
            ObjectMapper objectMapper,
            @Value("${app.kafka.user-tags.enabled:true}") boolean enabled,
            @Value("${app.kafka.bootstrap-servers:127.0.0.1:9092}") String bootstrapServers,
            @Value("${app.kafka.user-tags.topic:nova_user_tag_events}") String topic,
            @Value("${app.kafka.user-tags.acks:1}") String acks,
            @Value("${app.kafka.user-tags.linger-ms:0}") String lingerMs,
            @Value("${app.kafka.user-tags.retries:3}") String retries) {
        this.objectMapper = objectMapper;
        this.enabled = enabled;
        this.topic = topic;
        this.producer = enabled ? new KafkaProducer<>(producerProperties(bootstrapServers, acks, lingerMs, retries)) : null;
        this.executor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "user-tag-event-publisher");
            thread.setDaemon(true);
            return thread;
        });
    }

    public void publishInterestTagsUpdated(String userCode, String oldTags, String newTags, List<String> parsedTags) {
        if (!enabled || producer == null) {
            return;
        }
        executor.submit(() -> publishInterestTagsUpdatedAsync(userCode, oldTags, newTags, parsedTags));
    }

    private void publishInterestTagsUpdatedAsync(String userCode, String oldTags, String newTags, List<String> parsedTags) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("user_code", userCode);
        after.put("interest_tags", newTags == null ? "" : newTags);
        after.put("tags", parsedTags == null ? List.of() : parsedTags);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("op", "u");
        payload.put("source", "backend");
        payload.put("table", "users");
        payload.put("event_type", "interest_tags_update");
        payload.put("ts_ms", System.currentTimeMillis());
        payload.put("before", Map.of("interest_tags", oldTags == null ? "" : oldTags));
        payload.put("after", after);

        try {
            String value = objectMapper.writeValueAsString(payload);
            producer.send(new ProducerRecord<>(topic, userCode, value), (metadata, exception) -> {
                if (exception != null) {
                    log.warn("Failed to publish user tag event to Kafka topic {}", topic, exception);
                }
            });
        } catch (JsonProcessingException exception) {
            log.warn("Failed to serialize user tag event for Kafka", exception);
        } catch (RuntimeException exception) {
            log.warn("Failed to enqueue user tag event for Kafka topic {}", topic, exception);
        }
    }

    @PreDestroy
    public void close() {
        executor.shutdownNow();
        if (producer != null) {
            producer.flush();
            producer.close(Duration.ofSeconds(3));
        }
    }

    private Properties producerProperties(String bootstrapServers, String acks, String lingerMs, String retries) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, acks);
        properties.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        properties.put(ProducerConfig.RETRIES_CONFIG, retries);
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "1000");
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, "nova-backend-user-tag-event");
        return properties;
    }
}
