package com.example.nova.flink.train;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public class TrainingTaskTriggerJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String mysqlHost = params.get("mysql-host", "127.0.0.1");
        int mysqlPort = params.getInt("mysql-port", 3306);
        String mysqlUser = params.get("mysql-user", "flink_cdc");
        String mysqlPassword = params.get("mysql-password", "flink_cdc_123");
        String database = params.get("mysql-database", "flink-video");
        String logTable = params.get("behavior-table", "behavior_logs");

        MySqlSource<String> source = MySqlSource.<String>builder()
                .hostname(mysqlHost)
                .port(mysqlPort)
                .username(mysqlUser)
                .password(mysqlPassword)
                .databaseList(database)
                .tableList(database + "." + logTable)
                .serverTimeZone(params.get("server-time-zone", "Asia/Shanghai"))
                .startupOptions(startupOptions(params.get("startup-mode", "latest")))
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(params.getLong("checkpoint-ms", 10_000L));
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        DataStream<String> tasks = env.fromSource(source, WatermarkStrategy.noWatermarks(), "mysql-cdc-behavior-logs")
                .flatMap(new TrainingTriggerFunction(params))
                .name("training-task-trigger")
                .filter(value -> value != null && !value.trim().isEmpty());

        tasks.sinkTo(kafkaSink(params)).name("kafka-training-task-topic");
        tasks.addSink(new RedisTaskSink(params)).name("redis-training-task-queue");

        env.execute("nova-incremental-training-task-trigger");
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

    private static StartupOptions startupOptions(String startupMode) {
        if ("initial".equalsIgnoreCase(startupMode)) {
            return StartupOptions.initial();
        }
        if ("earliest".equalsIgnoreCase(startupMode)) {
            return StartupOptions.earliest();
        }
        return StartupOptions.latest();
    }

    static final class TrainingTriggerFunction extends RichFlatMapFunction<String, String> implements CheckpointedFunction {
        private final ParameterTool params;
        private transient ListState<String> checkpointedState;
        private int batchSize;
        private boolean countSnapshotRows;
        private long pendingCount;
        private Long startLogId;
        private Long endLogId;
        private long taskSequence;
        private List<Long> pendingLogIds;

        TrainingTriggerFunction(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            batchSize = params.getInt("batch-size", 30);
            countSnapshotRows = params.getBoolean("count-snapshot-rows", false);
            pendingLogIds = new ArrayList<>();
        }

        @Override
        public void flatMap(String cdcJson, Collector<String> out) throws Exception {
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
            if (pendingCount == 0) {
                startLogId = logId;
            }
            pendingCount++;
            if (logId != null) {
                endLogId = logId;
                pendingLogIds.add(logId);
            }

            if (pendingCount >= batchSize) {
                taskSequence++;
                out.collect(createTask());
                resetBatch();
            }
        }

        private String createTask() throws Exception {
            Map<String, Object> payload = new LinkedHashMap<>();
            String taskId = "train-" + System.currentTimeMillis() + "-" + taskSequence;
            payload.put("taskId", taskId);
            payload.put("type", "incremental_finetune");
            payload.put("status", "TODO");
            payload.put("trigger", "behavior_logs_batch");
            payload.put("batchSize", pendingCount);
            payload.put("threshold", batchSize);
            payload.put("startLogId", startLogId);
            payload.put("endLogId", endLogId);
            payload.put("logIds", new ArrayList<>(pendingLogIds));
            payload.put("models", modelNames());
            payload.put("createdAt", Instant.now().toString());
            return MAPPER.writeValueAsString(payload);
        }

        private List<String> modelNames() {
            String configured = params.get("models", "mmoe,kuairand");
            List<String> models = new ArrayList<>();
            for (String item : configured.split(",")) {
                String trimmed = item.trim();
                if (!trimmed.isEmpty()) {
                    models.add(trimmed);
                }
            }
            return models.isEmpty() ? Arrays.asList("mmoe", "kuairand") : models;
        }

        private void resetBatch() {
            pendingCount = 0;
            startLogId = null;
            endLogId = null;
            pendingLogIds.clear();
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            checkpointedState.clear();
            Map<String, Object> state = new LinkedHashMap<>();
            state.put("pendingCount", pendingCount);
            state.put("startLogId", startLogId);
            state.put("endLogId", endLogId);
            state.put("taskSequence", taskSequence);
            state.put("pendingLogIds", pendingLogIds);
            checkpointedState.add(MAPPER.writeValueAsString(state));
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            ListStateDescriptor<String> descriptor = new ListStateDescriptor<>("training-trigger-state", String.class);
            checkpointedState = context.getOperatorStateStore().getListState(descriptor);
            pendingLogIds = new ArrayList<>();
            if (context.isRestored()) {
                for (String saved : checkpointedState.get()) {
                    restoreState(saved);
                    break;
                }
            }
        }

        private void restoreState(String saved) throws Exception {
            if (saved == null || saved.trim().isEmpty()) {
                return;
            }
            JsonNode state = MAPPER.readTree(saved);
            pendingCount = state.path("pendingCount").asLong(0L);
            startLogId = state.hasNonNull("startLogId") ? state.path("startLogId").asLong() : null;
            endLogId = state.hasNonNull("endLogId") ? state.path("endLogId").asLong() : null;
            taskSequence = state.path("taskSequence").asLong(0L);
            pendingLogIds.clear();
            for (JsonNode item : state.path("pendingLogIds")) {
                pendingLogIds.add(item.asLong());
            }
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
