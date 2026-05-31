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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

@Service
public class MmoeRealtimePredictRequestPublisher {

    private static final Logger log = LoggerFactory.getLogger(MmoeRealtimePredictRequestPublisher.class);

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final boolean enabled;
    private final String topic;
    private final int candidateLimit;
    private final KafkaProducer<String, String> producer;

    public MmoeRealtimePredictRequestPublisher(
            JdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.mmoe-predict.enabled:true}") boolean enabled,
            @Value("${app.kafka.bootstrap-servers:127.0.0.1:9092}") String bootstrapServers,
            @Value("${app.kafka.mmoe-predict.topic:nova_mmoe_predict_requests}") String topic,
            @Value("${app.kafka.mmoe-predict.candidate-limit:8}") int candidateLimit,
            @Value("${app.kafka.mmoe-predict.acks:1}") String acks,
            @Value("${app.kafka.mmoe-predict.linger-ms:0}") String lingerMs,
            @Value("${app.kafka.mmoe-predict.retries:3}") String retries) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.enabled = enabled;
        this.topic = topic;
        this.candidateLimit = Math.max(1, candidateLimit);
        this.producer = enabled ? new KafkaProducer<>(producerProperties(bootstrapServers, acks, lingerMs, retries)) : null;
    }

    public void publish(String eventId, String userCode, String videoCode, String behaviorType) {
        if (!enabled || producer == null) {
            return;
        }
        try {
            List<Long> mmoePids = mmoePids();
            if (mmoePids.isEmpty()) {
                return;
            }
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("eventId", eventId);
            payload.put("triggerUserId", userCode);
            payload.put("triggerVideoId", videoCode);
            payload.put("behaviorType", behaviorType);
            payload.put("mmoeUserId", mmoeUserId());
            payload.put("mmoePids", mmoePids);
            payload.put("mmoeUserSource", "mysql:mmoe_interactions_1000.user_id");
            payload.put("mmoePidSource", "mysql:mmoe_interactions_1000.pid");
            payload.put("createdAt", Instant.now().toString());
            producer.send(new ProducerRecord<>(topic, eventId, objectMapper.writeValueAsString(payload)), (metadata, exception) -> {
                if (exception != null) {
                    log.warn("Failed to publish MMoE predict request to Kafka topic {}", topic, exception);
                }
            });
        } catch (JsonProcessingException exception) {
            log.warn("Failed to serialize MMoE predict request", exception);
        } catch (RuntimeException exception) {
            log.warn("Failed to enqueue MMoE predict request", exception);
        }
    }

    private List<Long> mmoePids() {
        return jdbcTemplate.queryForList("""
                SELECT pid
                FROM (
                  SELECT pid, MAX(id) AS last_id
                  FROM mmoe_interactions_1000
                  WHERE pid IS NOT NULL
                  GROUP BY pid
                  ORDER BY last_id DESC
                  LIMIT ?
                ) recent
                """, Long.class, candidateLimit);
    }

    private Long mmoeUserId() {
        return jdbcTemplate.queryForObject("""
                SELECT user_id
                FROM mmoe_interactions_1000
                WHERE user_id IS NOT NULL
                ORDER BY id DESC
                LIMIT 1
                """, Long.class);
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
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, "nova-backend-mmoe-predict-request");
        return properties;
    }
}
