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
import java.util.Map;
import java.util.Properties;

@Service
public class BehaviorLogKafkaPublisher {
    private static final Logger log = LoggerFactory.getLogger(BehaviorLogKafkaPublisher.class);

    private final ObjectMapper objectMapper;
    private final boolean enabled;
    private final String topic;
    private final KafkaProducer<String, String> producer;

    public BehaviorLogKafkaPublisher(
            ObjectMapper objectMapper,
            @Value("${app.kafka.behavior.enabled:true}") boolean enabled,
            @Value("${app.kafka.bootstrap-servers:127.0.0.1:9092}") String bootstrapServers,
            @Value("${app.kafka.behavior.topic:nova_behavior_logs}") String topic,
            @Value("${app.kafka.behavior.acks:1}") String acks,
            @Value("${app.kafka.behavior.linger-ms:0}") String lingerMs,
            @Value("${app.kafka.behavior.retries:3}") String retries) {
        this.objectMapper = objectMapper;
        this.enabled = enabled;
        this.topic = topic;
        this.producer = enabled ? new KafkaProducer<>(producerProperties(bootstrapServers, acks, lingerMs, retries)) : null;
    }

    public void publish(String key, Map<String, Object> payload) {
        if (!enabled || producer == null) {
            return;
        }
        try {
            String value = objectMapper.writeValueAsString(payload);
            producer.send(new ProducerRecord<>(topic, key, value), (metadata, exception) -> {
                if (exception != null) {
                    log.warn("Failed to publish behavior log to Kafka topic {}", topic, exception);
                }
            });
        } catch (JsonProcessingException exception) {
            log.warn("Failed to serialize behavior log for Kafka", exception);
        } catch (RuntimeException exception) {
            log.warn("Failed to enqueue behavior log for Kafka topic {}", topic, exception);
        }
    }

    @PreDestroy
    public void close() {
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
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, "nova-backend-behavior-log");
        return properties;
    }
}
