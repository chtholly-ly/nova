package com.example.nova.flink.mmoe;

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
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Serializable;
import java.net.HttpURLConnection;
import java.net.URL;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

public class MmoeRealtimePredictJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(params.getLong("checkpoint-ms", 10_000L));
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        /*
         * Source 算子：
         * 后端在用户产生实时行为后，会把需要重新打分的候选视频写入
         * nova_mmoe_predict_requests。Flink 从这个 topic 读取推理请求。
         */
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "192.168.88.161:9092"))
                .setTopics(params.get("request-topic", "nova_mmoe_predict_requests"))
                .setGroupId(params.get("kafka-group-id", "nova-mmoe-realtime-predict"))
                .setStartingOffsets(startingOffsets(params.get("kafka-startup-mode", "latest")))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        /*
         * flatMap 算子：
         * 一个请求里会携带多个候选 pid。PredictRequestScorer 会为每个 pid 构造
         * MMoE 需要的预测样本，调用 Python 模型服务打分，再把一个请求展开成多条
         * 已排序的 score 消息。
         */
        DataStream<String> scored = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-mmoe-predict-requests")
                .flatMap(new PredictRequestScorer(params))
                .name("build-mmoe-predict-samples-and-score");

        /*
         * Sink 算子：
         * Kafka 用来保留推理结果流，Redis 用来让后端或演示界面快速读取最新分数。
         */
        scored.sinkTo(kafkaSink(params)).name("kafka-mmoe-predict-scores");
        scored.addSink(new RedisScoreSink(params)).name("redis-mmoe-predict-scores");

        env.execute("nova-mmoe-realtime-predict");
    }

    private static OffsetsInitializer startingOffsets(String mode) {
        // 调试历史请求时用 earliest；线上实时推理通常用 latest。
        if ("earliest".equalsIgnoreCase(mode)) {
            return OffsetsInitializer.earliest();
        }
        return OffsetsInitializer.latest();
    }

    private static KafkaSink<String> kafkaSink(ParameterTool params) {
        // 推理结果对延迟更敏感，这里使用轻量 Kafka sink 配置。
        Properties producerConfig = new Properties();
        producerConfig.setProperty("acks", params.get("kafka-acks", "1"));
        producerConfig.setProperty("linger.ms", params.get("kafka-linger-ms", "0"));
        producerConfig.setProperty("retries", params.get("kafka-retries", "3"));
        return KafkaSink.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "192.168.88.161:9092"))
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(params.get("score-topic", "nova_mmoe_predict_scores"))
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliverGuarantee(DeliveryGuarantee.NONE)
                .setKafkaProducerConfig(producerConfig)
                .build();
    }

    /**
     * 实时推理核心算子。
     * 负责把 Kafka 请求转换成模型样本、调用 Python MMoE 服务、排序并输出分数。
     */
    public static final class PredictRequestScorer extends RichFlatMapFunction<String, String> {
        private final ParameterTool params;
        private transient Connection connection;
        private transient PreparedStatement featureStatement;
        private transient String modelScoreUrl;
        private transient int modelTimeoutMs;

        PredictRequestScorer(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            Class.forName("com.mysql.cj.jdbc.Driver");
            connection = DriverManager.getConnection(defaultMysqlUrl(params), params.get("mysql-user", "root"), params.get("mysql-password", ""));
            /*
             * 特征查询：
             * 本系统视频数量不多，实时推理阶段用 mmoe_interactions_1000 中的样本特征
             * 模拟线上特征表。Flink 根据候选 pid 查出最近一条样本，补齐模型需要的字段。
             */
            featureStatement = connection.prepareStatement(
                    "SELECT id, user_id, pid, author_id, category_id, category_level, parent_id, root_id,"
                            + " exposed_time, author_fans_count, watch_time, duration, cvm_like, click, comment,"
                            + " follow, collect, forward, hate, tag_name, title, p_hour, p_date, gender, age,"
                            + " mod_price, fre_city, fre_community_type, fre_city_level"
                            + " FROM " + params.get("mysql-feature-table", "mmoe_interactions_1000")
                            + " WHERE pid = ? ORDER BY id DESC LIMIT 1"
            );
            // Python 模型服务地址，默认接口是 models/model_service.py 的 /predict/mmoe。
            modelScoreUrl = params.get("model-score-url", "http://127.0.0.1:18080/predict/mmoe");
            modelTimeoutMs = params.getInt("model-timeout-ms", 5000);
        }

        @Override
        public void flatMap(String value, Collector<String> out) throws Exception {
            // 1. 解析后端写入 Kafka 的预测请求，里面包含用户、触发视频和候选 pid 列表。
            PredictRequest request = PredictRequest.parse(value);
            if (request.mmoePids.isEmpty()) {
                return;
            }
            // 2. 按 pid 查询特征表，把候选视频转换成模型输入样本。
            List<PredictSample> samples = new ArrayList<>();
            for (Long pid : request.mmoePids) {
                PredictSample sample = loadSample(pid, request);
                if (sample == null) {
                    continue;
                }
                samples.add(sample);
            }
            // 3. 调用 Python MMoE 模型服务返回 clickScore、likeScore 和 finalScore。
            List<ScoredItem> scored = scoreWithModel(request, samples);
            scored.sort(Comparator.comparingDouble((ScoredItem item) -> item.finalScore).reversed());
            // 4. 一个请求输出多条 Kafka 消息，每条消息是一条候选视频的最终推理分。
            int rank = 1;
            for (ScoredItem item : scored) {
                out.collect(item.toJson(request, rank++));
            }
        }

        private PredictSample loadSample(Long pid, PredictRequest request) throws Exception {
            featureStatement.setLong(1, pid);
            try (ResultSet rs = featureStatement.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                PredictSample sample = PredictSample.from(rs);
                sample.requestUserId = request.mmoeUserId;
                sample.triggerEventId = request.eventId;
                sample.generatedAt = Instant.now().toString();
                return sample;
            }
        }

        private List<ScoredItem> scoreWithModel(PredictRequest request, List<PredictSample> samples) throws Exception {
            if (samples.isEmpty()) {
                return new ArrayList<>();
            }
            // 组装 Python /predict/mmoe 需要的 JSON，请求体中 samples 是模型特征行。
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("eventId", request.eventId);
            payload.put("triggerUserId", request.triggerUserId);
            payload.put("mmoeUserId", request.mmoeUserId);
            payload.put("triggerVideoId", request.triggerVideoId);
            List<Map<String, Object>> sampleRows = new ArrayList<>();
            Map<Long, PredictSample> sampleByPid = new HashMap<>();
            for (PredictSample sample : samples) {
                sampleRows.add(sample.toModelRow());
                sampleByPid.put(sample.pid, sample);
            }
            payload.put("samples", sampleRows);

            // 使用 HTTP 调用 Python 模型服务。Python 侧负责加载 MMoE checkpoint 并完成前向推理。
            byte[] body = MAPPER.writeValueAsBytes(payload);
            HttpURLConnection http = (HttpURLConnection) new URL(modelScoreUrl).openConnection();
            http.setRequestMethod("POST");
            http.setConnectTimeout(modelTimeoutMs);
            http.setReadTimeout(modelTimeoutMs);
            http.setDoOutput(true);
            http.setRequestProperty("Content-Type", "application/json; charset=utf-8");
            try (OutputStream out = http.getOutputStream()) {
                out.write(body);
            }

            int status = http.getResponseCode();
            String response = readResponse(status >= 400 ? http.getErrorStream() : http.getInputStream());
            if (status >= 400) {
                throw new IllegalStateException("MMoE model scoring failed, status=" + status + ", body=" + response);
            }

            // 解析模型服务返回结果，并把分数和原始样本重新关联起来。
            JsonNode root = MAPPER.readTree(response);
            List<ScoredItem> scored = new ArrayList<>();
            JsonNode items = root.path("items");
            if (items.isArray()) {
                for (JsonNode itemNode : items) {
                    long pid = itemNode.path("pid").asLong();
                    PredictSample sample = sampleByPid.get(pid);
                    if (sample == null) {
                        continue;
                    }
                    ScoredItem item = new ScoredItem();
                    item.pid = pid;
                    item.clickScore = itemNode.path("clickScore").asDouble();
                    item.likeScore = itemNode.path("likeScore").asDouble();
                    item.finalScore = itemNode.path("finalScore").asDouble();
                    item.source = itemNode.path("source").asText("python-mmoe-model");
                    item.sample = sample;
                    scored.add(item);
                }
            }
            return scored;
        }

        private String readResponse(InputStream input) throws Exception {
            if (input == null) {
                return "";
            }
            StringBuilder builder = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    builder.append(line);
                }
            }
            return builder.toString();
        }

        @Override
        public void close() throws Exception {
            if (featureStatement != null) {
                featureStatement.close();
            }
            if (connection != null) {
                connection.close();
            }
        }
    }

    /**
     * Redis Sink。
     * 每个用户一个 Sorted Set：mmoe:predict:user:{mmoeUserId}，
     * member 是 pid，score 是 MMoE 实时推理分。
     */
    public static final class RedisScoreSink extends RichSinkFunction<String> {
        private final ParameterTool params;
        private transient Jedis jedis;
        private String keyPrefix;

        RedisScoreSink(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            jedis = new Jedis(params.get("redis-host", "127.0.0.1"), params.getInt("redis-port", 6379));
            String password = params.get("redis-password", "");
            if (!password.trim().isEmpty()) {
                jedis.auth(password);
            }
            keyPrefix = params.get("redis-key-prefix", "mmoe:predict:user:");
        }

        @Override
        public void invoke(String value, Context context) throws Exception {
            JsonNode node = MAPPER.readTree(value);
            String userId = node.path("mmoeUserId").asText(node.path("userId").asText("unknown"));
            String pid = node.path("pid").asText("");
            double score = node.path("finalScore").asDouble(0.0);
            String zsetKey = keyPrefix + userId;
            if (!pid.isEmpty()) {
                jedis.zadd(zsetKey, score, pid);
                jedis.expire(zsetKey, params.getInt("redis-ttl-seconds", 3600));
            }
            jedis.set("mmoe:predict:last", value);
        }

        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }

    /**
     * 后端写入 Kafka 的预测请求。
     * mmoePids 是候选视频 pid 列表，来自召回或当前触发行为附近的候选集。
     */
    public static final class PredictRequest implements Serializable {
        public String eventId;
        public String triggerUserId;
        public String mmoeUserId;
        public String triggerVideoId;
        public String behaviorType;
        public List<Long> mmoePids = new ArrayList<>();

        static PredictRequest parse(String json) throws Exception {
            JsonNode node = MAPPER.readTree(json);
            PredictRequest request = new PredictRequest();
            request.eventId = node.path("eventId").asText("");
            request.triggerUserId = node.path("triggerUserId").asText(node.path("userId").asText(""));
            request.mmoeUserId = node.path("mmoeUserId").asText(request.triggerUserId);
            request.triggerVideoId = node.path("triggerVideoId").asText("");
            request.behaviorType = node.path("behaviorType").asText("");
            JsonNode pids = node.has("mmoePids") ? node.path("mmoePids") : node.path("candidatePids");
            if (pids.isArray()) {
                for (JsonNode pid : pids) {
                    if (pid.canConvertToLong()) {
                        request.mmoePids.add(pid.asLong());
                    } else {
                        try {
                            request.mmoePids.add(Long.parseLong(pid.asText()));
                        } catch (Exception ignored) {
                        }
                    }
                }
            }
            return request;
        }
    }

    /**
     * 模型预测样本。
     * 字段结构对齐 MMoE / KuaiRand 训练集中用于在线推理的特征格式。
     */
    public static final class PredictSample implements Serializable {
        public String requestUserId;
        public String triggerEventId;
        public long pid;
        public long authorId;
        public long categoryId;
        public int categoryLevel;
        public long parentId;
        public long rootId;
        public long authorFansCount;
        public double watchTime;
        public double duration;
        public int pHour;
        public int age;
        public double modPrice;
        public int click;
        public int cvmLike;
        public int comment;
        public int follow;
        public int collect;
        public int forward;
        public int hate;
        public String gender;
        public String tagName;
        public String title;
        public String generatedAt;

        static PredictSample from(ResultSet rs) throws Exception {
            PredictSample sample = new PredictSample();
            sample.pid = rs.getLong("pid");
            sample.authorId = rs.getLong("author_id");
            sample.categoryId = rs.getLong("category_id");
            sample.categoryLevel = rs.getInt("category_level");
            sample.parentId = rs.getLong("parent_id");
            sample.rootId = rs.getLong("root_id");
            sample.authorFansCount = rs.getLong("author_fans_count");
            sample.watchTime = rs.getDouble("watch_time");
            sample.duration = rs.getDouble("duration");
            sample.pHour = rs.getInt("p_hour");
            sample.age = rs.getInt("age");
            sample.modPrice = rs.getDouble("mod_price");
            sample.click = rs.getInt("click");
            sample.cvmLike = rs.getInt("cvm_like");
            sample.comment = rs.getInt("comment");
            sample.follow = rs.getInt("follow");
            sample.collect = rs.getInt("collect");
            sample.forward = rs.getInt("forward");
            sample.hate = rs.getInt("hate");
            sample.gender = safe(rs.getString("gender"));
            sample.tagName = safe(rs.getString("tag_name"));
            sample.title = safe(rs.getString("title"));
            return sample;
        }

        Map<String, Object> toModelRow() {
            /*
             * 线上推理不能使用未来真实 label。
             * click、cvm_like 等标签字段在预测时置为 0；其余历史统计和内容特征保留。
             */
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("user_id", requestUserId);
            row.put("pid", pid);
            row.put("author_id", authorId);
            row.put("category_id", categoryId);
            row.put("category_level", categoryLevel);
            row.put("parent_id", parentId);
            row.put("root_id", rootId);
            row.put("author_fans_count", authorFansCount);
            row.put("watch_time", watchTime);
            row.put("duration", duration);
            row.put("cvm_like", 0);
            row.put("click", 0);
            row.put("comment", comment);
            row.put("follow", follow);
            row.put("collect", collect);
            row.put("forward", forward);
            row.put("hate", hate);
            row.put("tag_name", tagName);
            row.put("title", title);
            row.put("p_hour", pHour);
            row.put("gender", gender);
            row.put("age", age);
            row.put("mod_price", modPrice);
            return row;
        }
    }

    /**
     * Python 模型服务返回后的单条打分结果。
     */
    public static final class ScoredItem implements Serializable {
        public long pid;
        public double clickScore;
        public double likeScore;
        public double finalScore;
        public String source;
        public PredictSample sample;

        String toJson(PredictRequest request, int rank) throws Exception {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("eventId", request.eventId);
            payload.put("triggerUserId", request.triggerUserId);
            payload.put("mmoeUserId", request.mmoeUserId);
            payload.put("triggerVideoId", request.triggerVideoId);
            payload.put("behaviorType", request.behaviorType);
            payload.put("pid", pid);
            payload.put("rank", rank);
            payload.put("clickScore", round(clickScore));
            payload.put("likeScore", round(likeScore));
            payload.put("finalScore", round(finalScore));
            payload.put("source", source == null ? "python-mmoe-model" : source);
            Map<String, Object> samplePayload = new LinkedHashMap<>();
            samplePayload.put("authorId", sample.authorId);
            samplePayload.put("categoryId", sample.categoryId);
            samplePayload.put("categoryLevel", sample.categoryLevel);
            samplePayload.put("parentId", sample.parentId);
            samplePayload.put("rootId", sample.rootId);
            samplePayload.put("pHour", sample.pHour);
            samplePayload.put("gender", sample.gender);
            samplePayload.put("tagName", sample.tagName);
            samplePayload.put("title", sample.title);
            payload.put("sample", samplePayload);
            payload.put("generatedAt", sample.generatedAt);
            return MAPPER.writeValueAsString(payload);
        }
    }

    private static ScoredItem score(PredictSample sample) {
        // 本地兜底打分函数，保留用于模型服务不可用时的开发调试。
        double watchRatio = sample.duration <= 0 ? 0.0 : Math.min(1.0, Math.max(0.0, sample.watchTime / sample.duration));
        double fanFeature = Math.min(1.0, Math.log1p(Math.max(0.0, sample.authorFansCount)) / 12.0);
        double hourFeature = sample.pHour >= 18 || sample.pHour <= 1 ? 0.12 : 0.0;
        double youngFeature = sample.age > 0 && sample.age < 30 ? 0.08 : 0.0;
        double clickLogit = -1.35
                + 1.75 * watchRatio
                + 0.55 * fanFeature
                + 0.35 * sample.click
                + 0.18 * sample.comment
                + 0.14 * sample.collect
                - 0.75 * sample.hate
                + hourFeature
                + stableNoise(sample.requestUserId, sample.pid, "click");
        double likeLogit = -2.1
                + 1.25 * watchRatio
                + 0.45 * fanFeature
                + 0.9 * sample.cvmLike
                + 0.22 * sample.follow
                + 0.18 * sample.forward
                - 0.65 * sample.hate
                + youngFeature
                + stableNoise(sample.requestUserId, sample.pid, "like");
        ScoredItem item = new ScoredItem();
        item.pid = sample.pid;
        item.clickScore = sigmoid(clickLogit);
        item.likeScore = sigmoid(likeLogit);
        item.finalScore = 0.6 * item.clickScore + 0.4 * item.likeScore;
        item.sample = sample;
        return item;
    }

    private static double sigmoid(double value) {
        return 1.0 / (1.0 + Math.exp(-value));
    }

    private static double stableNoise(String userId, long pid, String task) {
        int hash = Math.abs((String.valueOf(userId) + ":" + pid + ":" + task).hashCode());
        return (hash % 1000) / 10000.0;
    }

    private static double round(double value) {
        return Double.parseDouble(String.format(Locale.US, "%.6f", value));
    }

    private static String safe(String value) {
        return value == null || value.trim().isEmpty() ? "unknown" : value.trim();
    }

    private static String defaultMysqlUrl(ParameterTool params) {
        String host = params.get("mysql-host", "192.168.88.1");
        String port = params.get("mysql-port", "3306");
        String database = params.get("mysql-database", "flink-video");
        return "jdbc:mysql://" + host + ":" + port + "/" + database
                + "?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&characterEncoding=utf8";
    }
}
