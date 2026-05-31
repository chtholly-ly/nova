package com.example.nova.flink.cf;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.SetParams;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class PearsonCollaborativeFilteringJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        /*
         * Source 算子：
         * 后端把用户曝光、点击、点赞、收藏等行为写入 Kafka 的 nova_behavior_logs。
         * 
         */
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "127.0.0.1:9092"))
                .setTopics(params.get("behavior-topic", "nova_behavior_logs"))
                .setGroupId(params.get("kafka-group-id", "nova-pearson-cf"))
                .setStartingOffsets(startingOffsets(params.get("kafka-startup-mode", "latest")))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(params.getLong("checkpoint-ms", 10_000L));
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        /*
         * map 算子：
         * PearsonRecallFunction 会把一条行为日志解析成用户-视频隐式评分，
         * 并在算子内维护 user -> video -> score 与 video -> users 两个状态表。
         *
         * filter 算子：
         * 协同过滤需要有相似用户和候选视频。如果当前行为暂时算不出召回结果，
         * map 会返回 null，这里过滤掉空结果，避免写入无意义消息。
         */
        DataStream<String> recommendations = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-behavior-logs")
                .map(new PearsonRecallFunction(params))
                .name("pearson-cf-recall")
                .filter(value -> value != null && !value.trim().isEmpty());

        /*
         * Sink 算子：
         * Kafka 保存召回结果，方便下游观察和接入；
         * Redis 保存 recall:cf:user:{userId}，供后端推荐接口快速合并召回候选。
         */
        recommendations.sinkTo(kafkaSink(params)).name("kafka-pearson-cf-topic");
        recommendations.addSink(new RedisRecallSink(params)).name("redis-pearson-cf-cache");

        env.execute("nova-pearson-collaborative-filtering-recall");
    }

    private static OffsetsInitializer startingOffsets(String mode) {
        // 
        if ("earliest".equalsIgnoreCase(mode)) {
            return OffsetsInitializer.earliest();
        }
        return OffsetsInitializer.latest();
    }

    private static KafkaSink<String> kafkaSink(ParameterTool params) {
        String topic = params.get("kafka-topic", "nova_recall_cf");
        return KafkaSink.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "127.0.0.1:9092"))
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
    }

    /**
     * 核心实时计算算子。
     * 生产环境可以把这些 Map 换成 Flink keyed state / RocksDB state backend。
     */
    static final class PearsonRecallFunction extends RichMapFunction<String, String> {
        private final ParameterTool params;
        private transient Map<String, Map<String, Double>> userVideoScores;
        private transient Map<String, Set<String>> videoUsers;
        private transient IdCodeLookup idCodeLookup;
        private int topN;
        private int maxNeighbors;

        PearsonRecallFunction(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            // userVideoScores 表示用户兴趣向量：一个用户对多个视频的隐式评分。
            userVideoScores = new HashMap<>();
            // videoUsers 是倒排索引：看过同一个视频的用户会成为相似用户候选。
            videoUsers = new HashMap<>();
            // 行为日志里可能同时出现数据库 id 和业务 code，这里负责做一次轻量转换。
            idCodeLookup = new IdCodeLookup(params);
            topN = params.getInt("top-n", 20);
            maxNeighbors = params.getInt("max-neighbors", 50);
        }

        @Override
        public String map(String cdcJson) throws Exception {
            // 1. 解析 Kafka 中的行为 JSON，并把点击、点赞、停留时长等行为转成隐式评分。
            BehaviorEvent event = BehaviorEvent.fromCdcJson(cdcJson, idCodeLookup);
            if (event == null || event.userId == null || event.videoId == null) {
                return null;
            }

            // 2. 增量更新当前用户的兴趣向量，同时维护视频到用户的倒排索引。
            userVideoScores.computeIfAbsent(event.userId, ignored -> new HashMap<>())
                    .merge(event.videoId, event.score, Math::max);
            videoUsers.computeIfAbsent(event.videoId, ignored -> new LinkedHashSet<>()).add(event.userId);

            // 3. 找到和当前用户看过共同视频的用户，使用 Pearson 相关系数计算相似度。
            Map<String, Double> currentVector = userVideoScores.getOrDefault(event.userId, Collections.emptyMap());
            Set<String> neighborCandidates = candidateNeighbors(currentVector.keySet(), event.userId);
            List<Neighbor> neighbors = neighborCandidates.stream()
                    .map(userId -> new Neighbor(userId, pearson(currentVector, userVideoScores.getOrDefault(userId, Collections.emptyMap()))))
                    .filter(neighbor -> neighbor.similarity > 0)
                    .sorted(Comparator.comparingDouble((Neighbor item) -> item.similarity).reversed())
                    .limit(maxNeighbors)
                    .collect(Collectors.toList());

            // 4. 从相似用户看过、当前用户没看过的视频中生成候选召回集。
            Map<String, CandidateScore> scores = new HashMap<>();
            for (Neighbor neighbor : neighbors) {
                Map<String, Double> neighborVector = userVideoScores.getOrDefault(neighbor.userId, Collections.emptyMap());
                for (Map.Entry<String, Double> entry : neighborVector.entrySet()) {
                    String candidateVideo = entry.getKey();
                    if (currentVector.containsKey(candidateVideo)) {
                        continue;
                    }
                    CandidateScore score = scores.computeIfAbsent(candidateVideo, CandidateScore::new);
                    score.score += neighbor.similarity * entry.getValue();
                    score.neighborCount++;
                    score.bestSimilarity = Math.max(score.bestSimilarity, neighbor.similarity);
                }
            }

            // 5. 按协同过滤分数排序，取 TopN；如果没有候选，说明当前数据还不足以形成 CF 召回。
            List<RecallItem> recalls = scores.values().stream()
                    .sorted(Comparator.comparingDouble((CandidateScore item) -> item.score).reversed())
                    .limit(topN)
                    .map(CandidateScore::toRecallItem)
                    .collect(Collectors.toList());
            if (recalls.isEmpty()) {
                return null;
            }

            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("type", "pearson_cf_recall");
            payload.put("userId", event.userId);
            payload.put("triggerVideoId", event.videoId);
            payload.put("triggerScore", event.score);
            payload.put("neighbors", neighbors);
            payload.put("topN", topN);
            payload.put("generatedAt", Instant.now().toString());
            payload.put("items", recalls);
            return MAPPER.writeValueAsString(payload);
        }

        private Set<String> candidateNeighbors(Set<String> watchedVideos, String currentUser) {
            // 通过共同视频找相似用户候选，避免和全量用户两两计算。
            Set<String> candidates = new HashSet<>();
            for (String videoId : watchedVideos) {
                candidates.addAll(videoUsers.getOrDefault(videoId, Collections.emptySet()));
            }
            candidates.remove(currentUser);
            return candidates;
        }
    }

    /**
     * Redis Sink。
     * 使用 Sorted Set 保存召回视频，score 是协同过滤分数，后端推荐服务会读取该 key。
     */
    static final class RedisRecallSink extends RichSinkFunction<String> {
        private final ParameterTool params;
        private transient Jedis jedis;
        private int ttlSeconds;

        RedisRecallSink(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            jedis = new Jedis(params.get("redis-host", "127.0.0.1"), params.getInt("redis-port", 6379));
            String password = params.get("redis-password", "");
            if (!password.trim().isEmpty()) {
                jedis.auth(password);
            }
            ttlSeconds = params.getInt("redis-ttl-seconds", 1800);
        }

        @Override
        public void invoke(String value, Context context) throws Exception {
            JsonNode root = MAPPER.readTree(value);
            String userId = root.path("userId").asText();
            String zsetKey = "recall:cf:user:" + userId;
            jedis.del(zsetKey);
            for (JsonNode item : root.path("items")) {
                String videoId = item.path("videoId").asText();
                double score = item.path("score").asDouble();
                jedis.zadd(zsetKey, score, videoId);
                jedis.set("recall:cf:detail:" + userId + ":" + videoId, item.toString(), SetParams.setParams().ex(ttlSeconds));
            }
            jedis.expire(zsetKey, ttlSeconds);
            jedis.set("recall:cf:last:" + userId, value, SetParams.setParams().ex(ttlSeconds));
        }

        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }

    /**
     * 轻量维表查询。
     * Kafka 日志以 id 为主时，Flink 需要查 MySQL 把 id 映射成 user_code / video_code，
     * 这样 Redis key 和后端已有推荐逻辑都能兼容。
     */
    static final class IdCodeLookup {
        private final ParameterTool params;
        private final Map<String, String> userCodeById = new HashMap<>();
        private final Map<String, String> videoCodeById = new HashMap<>();
        private long lastRefresh = 0;

        IdCodeLookup(ParameterTool params) {
            this.params = params;
        }

        String userCode(String rawUserId) {
            refreshIfNeeded();
            return userCodeById.getOrDefault(rawUserId, rawUserId);
        }

        String videoCode(String rawVideoId) {
            refreshIfNeeded();
            return videoCodeById.getOrDefault(rawVideoId, rawVideoId);
        }

        private void refreshIfNeeded() {
            long now = System.currentTimeMillis();
            if (now - lastRefresh < params.getLong("id-refresh-ms", 30_000L)) {
                return;
            }
            synchronized (this) {
                if (now - lastRefresh < params.getLong("id-refresh-ms", 30_000L)) {
                    return;
                }
                loadMappings();
                lastRefresh = now;
            }
        }

        private void loadMappings() {
            String url = "jdbc:mysql://" + params.get("mysql-host", "127.0.0.1") + ":"
                    + params.getInt("mysql-port", 3306) + "/"
                    + params.get("mysql-database", "nova")
                    + "?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai";
            try (Connection connection = DriverManager.getConnection(
                    url,
                    params.get("mysql-user", "flink_cdc"),
                    params.get("mysql-password", "flink_cdc_123"))) {
                try (Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery("SELECT id, user_code FROM users")) {
                    while (rs.next()) {
                        userCodeById.put(String.valueOf(rs.getLong("id")), rs.getString("user_code"));
                    }
                }
                try (Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery("SELECT id, video_code FROM videos")) {
                    while (rs.next()) {
                        videoCodeById.put(String.valueOf(rs.getLong("id")), rs.getString("video_code"));
                    }
                }
            } catch (Exception exception) {
                exception.printStackTrace();
            }
        }
    }

    /**
     * Flink 内部使用的行为事件。
     * 这里只保留协同过滤需要的 userId、videoId 和隐式反馈分数。
     */
    static final class BehaviorEvent {
        final String userId;
        final String videoId;
        final double score;

        BehaviorEvent(String userId, String videoId, double score) {
            this.userId = userId;
            this.videoId = videoId;
            this.score = score;
        }

        static BehaviorEvent fromCdcJson(String cdcJson, IdCodeLookup lookup) throws Exception {
            // 后端写入 Kafka 的消息保持 Debezium 风格：op + after。
            JsonNode root = MAPPER.readTree(cdcJson);
            String op = root.path("op").asText();
            JsonNode after = root.path("after");
            if ("d".equals(op) || after.isMissingNode() || after.isNull()) {
                return null;
            }
            String rawUserId = coalesce(after, "user_code", "user_id");
            String rawVideoId = coalesce(after, "video_code", "video_id");
            if (rawUserId == null || rawVideoId == null) {
                return null;
            }
            String userId = after.hasNonNull("user_code") ? rawUserId : lookup.userCode(rawUserId);
            String videoId = after.hasNonNull("video_code") ? rawVideoId : lookup.videoCode(rawVideoId);
            return new BehaviorEvent(userId, videoId, behaviorScore(after));
        }

        private static String coalesce(JsonNode node, String... fields) {
            for (String field : fields) {
                JsonNode value = node.path(field);
                if (!value.isMissingNode() && !value.isNull() && !value.asText().trim().isEmpty()) {
                    return value.asText();
                }
            }
            return null;
        }

        private static double behaviorScore(JsonNode event) {
            // 将多种行为折算成隐式评分：强互动权重更高，负反馈降低分数。
            double score = 1.0;
            score += event.path("is_click").asInt(0) * 1.5;
            score += event.path("click").asInt(0) * 1.5;
            score += event.path("is_like").asInt(0) * 3.0;
            score += event.path("cvm_like").asInt(0) * 3.0;
            score += event.path("collect").asInt(0) * 4.0;
            score += event.path("comment").asInt(0) * 2.5;
            score += event.path("follow").asInt(0) * 2.0;
            score += event.path("forward").asInt(0) * 1.5;
            score -= event.path("hate").asInt(0) * 5.0;
            double watchTime = Math.max(event.path("watch_time").asDouble(0), event.path("play_time_ms").asDouble(0) / 1000.0);
            double duration = Math.max(event.path("duration").asDouble(0), event.path("duration_ms").asDouble(0) / 1000.0);
            if (duration > 0) {
                score += Math.min(1.0, watchTime / duration) * 3.0;
            }
            return Math.max(0.1, score);
        }
    }

    static final class Neighbor {
        public final String userId;
        public final double similarity;

        Neighbor(String userId, double similarity) {
            this.userId = userId;
            this.similarity = similarity;
        }
    }

    static final class CandidateScore {
        final String videoId;
        double score;
        int neighborCount;
        double bestSimilarity;

        CandidateScore(String videoId) {
            this.videoId = videoId;
        }

        RecallItem toRecallItem() {
            return new RecallItem(videoId, round(score), neighborCount, round(bestSimilarity));
        }
    }

    static final class RecallItem {
        public final String videoId;
        public final double score;
        public final int neighborCount;
        public final double bestSimilarity;

        RecallItem(String videoId, double score, int neighborCount, double bestSimilarity) {
            this.videoId = videoId;
            this.score = score;
            this.neighborCount = neighborCount;
            this.bestSimilarity = bestSimilarity;
        }
    }

    private static double pearson(Map<String, Double> left, Map<String, Double> right) {
        // Pearson 至少需要两个共同视频，否则相似度不稳定，直接返回 0。
        List<String> common = left.keySet().stream().filter(right::containsKey).collect(Collectors.toList());
        int n = common.size();
        if (n < 2) {
            return 0.0;
        }
        double leftMean = common.stream().mapToDouble(left::get).average().orElse(0);
        double rightMean = common.stream().mapToDouble(right::get).average().orElse(0);
        double numerator = 0;
        double leftDenominator = 0;
        double rightDenominator = 0;
        for (String videoId : common) {
            double leftDelta = left.get(videoId) - leftMean;
            double rightDelta = right.get(videoId) - rightMean;
            numerator += leftDelta * rightDelta;
            leftDenominator += leftDelta * leftDelta;
            rightDenominator += rightDelta * rightDelta;
        }
        if (leftDenominator == 0 || rightDenominator == 0) {
            return 0.0;
        }
        return round(numerator / Math.sqrt(leftDenominator * rightDenominator));
    }

    private static double round(double value) {
        return Math.round(value * 10000.0) / 10000.0;
    }
}
