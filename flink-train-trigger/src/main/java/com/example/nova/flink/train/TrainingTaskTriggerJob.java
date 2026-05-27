package com.example.nova.flink.train;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.AllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public class TrainingTaskTriggerJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "127.0.0.1:9092"))
                .setTopics(params.get("behavior-topic", "nova_behavior_logs"))
                .setGroupId(params.get("kafka-group-id", "nova-train-trigger"))
                .setStartingOffsets(startingOffsets(params.get("kafka-startup-mode", "latest")))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(params.getLong("checkpoint-ms", 10_000L));
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        DataStream<String> tasks = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-behavior-logs")
                .flatMap(new BehaviorEventParser(params))
                .name("parse-behavior-events")
                .windowAll(TumblingProcessingTimeWindows.of(Time.minutes(params.getInt("window-minutes", 1))))
                .apply(new TrainingWindowFunction(params))
                .name("one-minute-training-task-trigger")
                .filter(value -> value != null && !value.trim().isEmpty());

        tasks.sinkTo(kafkaSink(params)).name("kafka-training-task-topic");
        tasks.addSink(new RedisTaskSink(params)).name("redis-training-task-queue");

        env.execute("nova-incremental-training-task-trigger");
    }

    private static OffsetsInitializer startingOffsets(String mode) {
        if ("earliest".equalsIgnoreCase(mode)) {
            return OffsetsInitializer.earliest();
        }
        return OffsetsInitializer.latest();
    }

    private static KafkaSink<String> kafkaSink(ParameterTool params) {
        String topic = params.get("kafka-topic", "nova_train_tasks");
        Properties producerConfig = new Properties();
        producerConfig.setProperty("acks", params.get("kafka-acks", "1"));
        producerConfig.setProperty("linger.ms", params.get("kafka-linger-ms", "0"));
        producerConfig.setProperty("retries", params.get("kafka-retries", "3"));
        producerConfig.setProperty("request.timeout.ms", params.get("kafka-request-timeout-ms", "30000"));
        return KafkaSink.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "127.0.0.1:9092"))
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliverGuarantee(DeliveryGuarantee.NONE)
                .setKafkaProducerConfig(producerConfig)
                .build();
    }

    static final class BehaviorEventParser extends RichFlatMapFunction<String, BehaviorEvent> {
        private final ParameterTool params;
        private boolean countSnapshotRows;

        BehaviorEventParser(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            countSnapshotRows = params.getBoolean("count-snapshot-rows", false);
        }

        @Override
        public void flatMap(String cdcJson, Collector<BehaviorEvent> out) throws Exception {
            JsonNode root = MAPPER.readTree(cdcJson);
            String op = root.path("op").asText();
            if (!"c".equals(op) && !(countSnapshotRows && "r".equals(op))) {
                return;
            }

            JsonNode after = root.path("after");
            if (after.isMissingNode() || after.isNull()) {
                return;
            }

            Long logId = after.hasNonNull("id") ? after.path("id").asLong() : null;
            out.collect(new BehaviorEvent(logId));
        }
    }

    static final class TrainingWindowFunction implements AllWindowFunction<BehaviorEvent, String, TimeWindow> {
        private final ParameterTool params;
        private long taskSequence;

        TrainingWindowFunction(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void apply(TimeWindow window, Iterable<BehaviorEvent> events, Collector<String> out) throws Exception {
            long count = 0L;
            Long startLogId = null;
            Long endLogId = null;
            List<Long> logIds = new ArrayList<>();
            for (BehaviorEvent event : events) {
                count++;
                if (event.logId != null) {
                    if (startLogId == null) {
                        startLogId = event.logId;
                    }
                    endLogId = event.logId;
                    logIds.add(event.logId);
                }
            }
            if (count == 0) {
                return;
            }
            taskSequence++;
            out.collect(createTask(window, count, startLogId, endLogId, logIds));
        }

        private String createTask(
                TimeWindow window,
                long count,
                Long startLogId,
                Long endLogId,
                List<Long> logIds) throws Exception {
            Map<String, Object> payload = new LinkedHashMap<>();
            String taskId = "train-" + System.currentTimeMillis() + "-" + taskSequence;
            payload.put("taskId", taskId);
            payload.put("type", "incremental_finetune");
            payload.put("status", "TODO");
            payload.put("trigger", "behavior_logs_time_window");
            payload.put("windowType", "tumbling_processing_time");
            payload.put("windowMinutes", params.getInt("window-minutes", 1));
            payload.put("windowStart", Instant.ofEpochMilli(window.getStart()).toString());
            payload.put("windowEnd", Instant.ofEpochMilli(window.getEnd()).toString());
            payload.put("eventCount", count);
            payload.put("startLogId", startLogId);
            payload.put("endLogId", endLogId);
            payload.put("logIds", logIds);
            payload.put("models", modelNames());
            payload.put("createdAt", Instant.now().toString());
            return MAPPER.writeValueAsString(payload);
        }

        private List<String> modelNames() {
            String configured = params.get("models", "mmoe");
            List<String> models = new ArrayList<>();
            for (String item : configured.split(",")) {
                String trimmed = item.trim();
                if (!trimmed.isEmpty()) {
                    models.add(trimmed);
                }
            }
            return models.isEmpty() ? Collections.singletonList("mmoe") : models;
        }
    }

    static final class BehaviorEvent implements Serializable {
        private static final long serialVersionUID = 1L;

        private final Long logId;

        BehaviorEvent(Long logId) {
            this.logId = logId;
        }
    }

    static final class RedisTaskSink extends RichSinkFunction<String> {
        private final ParameterTool params;
        private transient Jedis jedis;
        private String todoKey;

        RedisTaskSink(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            jedis = new Jedis(params.get("redis-host", "127.0.0.1"), params.getInt("redis-port", 6379));
            String password = params.get("redis-password", "");
            if (!password.trim().isEmpty()) {
                jedis.auth(password);
            }
            todoKey = params.get("task-todo-key", "task:todo");
        }

        @Override
        public void invoke(String value, Context context) {
            jedis.rpush(todoKey, value);
            jedis.set("task:last:todo", value);
        }

        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }
}
