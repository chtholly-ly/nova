package com.example.nova.flink.tag;

import com.fasterxml.jackson.core.type.TypeReference;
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
import java.util.Comparator;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class UserInterestTagRecallJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        /*
         * Source 算子：
         * 标签召回同时消费两类 Kafka 数据：
         * 1. nova_behavior_logs：用户曝光、点击、点赞、收藏等实时行为。
         * 2. nova_user_tag_events：用户主动修改兴趣标签时产生的事件。
         * 两类消息都会触发后续 map 算子重新计算用户的标签召回结果。
         */
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "127.0.0.1:9092"))
                .setTopics(inputTopics(params))
                .setGroupId(params.get("kafka-group-id", "nova-tag-recall"))
                .setStartingOffsets(startingOffsets(params.get("kafka-startup-mode", "latest")))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(params.getLong("checkpoint-ms", 10_000L));
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        /*
         * map 算子：
         * TagRecallFunction 把行为日志或兴趣标签变更事件转换成用户兴趣集合，
         * 再读取 MySQL 中当前可公开视频，按标签匹配度、热度、新鲜度计算召回分。
         *
         * filter 算子：
         * 用户没有标签或没有命中公开视频时不会输出结果，这里过滤空消息。
         */
        DataStream<String> outputs = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-tag-recall-input")
                .map(new TagRecallFunction(params))
                .name("tag-recall")
                .filter(value -> value != null && !value.trim().isEmpty());

        /*
         * Sink 算子：
         * Kafka topic nova_recall_tag 用于观察实时召回结果；
         * Redis key recall:tag:user:{userId} 用于后端推荐接口快速读取候选视频。
         */
        outputs.sinkTo(kafkaSink(params)).name("kafka-tag-recall-topic");
        outputs.addSink(new RedisRecallSink(params)).name("redis-tag-recall-cache");

        env.execute("nova-user-interest-tag-recall");
    }

    private static List<String> inputTopics(ParameterTool params) {
        // 支持逗号分隔的多个 topic，方便一个 Flink Source 同时接行为和标签事件。
        List<String> topics = new ArrayList<>();
        addTopic(topics, params.get("behavior-topic", "nova_behavior_logs"));
        addTopic(topics, params.get("tag-topic", "nova_user_tag_events"));
        return topics;
    }

    private static void addTopic(List<String> topics, String raw) {
        if (raw == null) {
            return;
        }
        for (String topic : raw.split(",")) {
            String safe = topic.trim();
            if (!safe.isEmpty() && !topics.contains(safe)) {
                topics.add(safe);
            }
        }
    }

    private static OffsetsInitializer startingOffsets(String mode) {
        // 演示历史数据时用 earliest；线上只处理新事件时用 latest。
        if ("earliest".equalsIgnoreCase(mode)) {
            return OffsetsInitializer.earliest();
        }
        return OffsetsInitializer.latest();
    }

    private static KafkaSink<String> kafkaSink(ParameterTool params) {
        String topic = params.get("kafka-topic", "nova_recall_tag");
        return KafkaSink.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "127.0.0.1:9092"))
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
    }

    /**
     * 核心标签召回算子。
     * 该算子把 Kafka 事件转换成用户兴趣，再对 MySQL 中的视频候选集进行实时打分。
     */
    static final class TagRecallFunction extends RichMapFunction<String, String> {
        private final ParameterTool params;
        private transient VideoCandidateCache cache;
        private transient UserInterestLookup userInterestLookup;
        private int topN;
        private boolean ignoreExposure;

        TagRecallFunction(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            topN = params.getInt("top-n", 20);
            // 曝光日志数量大、信号弱，默认不让曝光触发召回，避免低价值消息刷屏。
            ignoreExposure = params.getBoolean("ignore-exposure", true);
            // 视频候选集定时从 MySQL 刷新，保存当前可公开视频及其标签、热度信息。
            cache = new VideoCandidateCache(params);
            // 用户兴趣标签定时从 MySQL 刷新，也可以被 nova_user_tag_events 立即触发。
            userInterestLookup = new UserInterestLookup(params);
        }

        @Override
        public String map(String behaviorJson) throws Exception {
            // 1. 将行为日志或兴趣标签事件抽象成统一的 UserInterestEvent。
            UserInterestEvent event = UserInterestEvent.fromBehaviorJson(behaviorJson, userInterestLookup, ignoreExposure);
            if (event == null || event.userId == null || event.tags.isEmpty()) {
                return null;
            }

            // 2. 遍历当前视频候选集，对每个公开视频计算标签匹配分、热度分和新鲜度分。
            List<VideoCandidate> candidates = cache.currentVideos();
            List<RecallItem> recalls = candidates.stream()
                    .filter(video -> !"private".equalsIgnoreCase(video.visibility))
                    .map(video -> RecallItem.from(event, video))
                    .filter(item -> item.score > 0)
                    .sorted(Comparator.comparingDouble((RecallItem item) -> item.score).reversed())
                    .limit(topN)
                    .collect(Collectors.toList());

            if (recalls.isEmpty()) {
                return null;
            }

            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("type", "tag_recall");
            payload.put("userId", event.userId);
            payload.put("tags", event.tags);
            payload.put("triggerVideoId", event.triggerVideoId);
            payload.put("triggerBehavior", event.behaviorType);
            payload.put("topN", topN);
            payload.put("generatedAt", Instant.now().toString());
            payload.put("items", recalls);
            return MAPPER.writeValueAsString(payload);
        }
    }

    /**
     * Redis Sink。
     * Sorted Set 的 member 是 videoId，score 是标签召回分数。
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
            String zsetKey = "recall:tag:user:" + userId;
            jedis.del(zsetKey);
            for (JsonNode item : root.path("items")) {
                String videoId = item.path("videoId").asText();
                double score = item.path("score").asDouble();
                jedis.zadd(zsetKey, score, videoId);
                jedis.set("recall:tag:detail:" + userId + ":" + videoId, item.toString(), SetParams.setParams().ex(ttlSeconds));
            }
            jedis.expire(zsetKey, ttlSeconds);
            jedis.set("recall:tag:last:" + userId, value, SetParams.setParams().ex(ttlSeconds));
        }

        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }

    /**
     * 用户兴趣维表。
     * 通过 MySQL 查询 user id -> user_code，以及 user_code -> interest_tags。
     */
    static final class UserInterestLookup {
        private final ParameterTool params;
        private final Map<String, String> userCodeById = new HashMap<>();
        private final Map<String, List<String>> interestTagsByUserCode = new HashMap<>();
        private long lastRefresh = 0;

        UserInterestLookup(ParameterTool params) {
            this.params = params;
        }

        String userCode(String rawUserId) {
            refreshIfNeeded();
            return userCodeById.getOrDefault(rawUserId, rawUserId);
        }

        List<String> interestTags(String userCode) {
            refreshIfNeeded();
            return interestTagsByUserCode.getOrDefault(userCode, Collections.emptyList());
        }

        private void refreshIfNeeded() {
            // 维表不是每条消息都查库，而是按 user-refresh-ms 做本地缓存刷新。
            long now = System.currentTimeMillis();
            if (now - lastRefresh < params.getLong("user-refresh-ms", 30_000L)) {
                return;
            }
            synchronized (this) {
                if (now - lastRefresh < params.getLong("user-refresh-ms", 30_000L)) {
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
                    params.get("mysql-password", "flink_cdc_123"));
                 Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery("SELECT id, user_code, interest_tags FROM users")) {
                userCodeById.clear();
                interestTagsByUserCode.clear();
                while (rs.next()) {
                    String id = String.valueOf(rs.getLong("id"));
                    String userCode = rs.getString("user_code");
                    if (userCode == null || userCode.trim().isEmpty()) {
                        continue;
                    }
                    userCodeById.put(id, userCode);
                    interestTagsByUserCode.put(userCode, parsePipeTags(rs.getString("interest_tags")));
                }
            } catch (Exception exception) {
                exception.printStackTrace();
            }
        }
    }

    /**
     * 视频候选集缓存。
     * 标签召回面对的是所有已发布公开视频，所以这里按固定间隔从 MySQL 拉取视频信息。
     */
    static final class VideoCandidateCache {
        private final ParameterTool params;
        private final AtomicLong lastRefresh = new AtomicLong(0);
        private volatile List<VideoCandidate> cached = Collections.emptyList();

        VideoCandidateCache(ParameterTool params) {
            this.params = params;
        }

        List<VideoCandidate> currentVideos() {
            // video-refresh-ms 控制候选池刷新频率，减少每条 Kafka 消息都查库的压力。
            long now = System.currentTimeMillis();
            long intervalMs = params.getLong("video-refresh-ms", 30_000L);
            if (now - lastRefresh.get() > intervalMs) {
                synchronized (this) {
                    if (now - lastRefresh.get() > intervalMs) {
                        cached = loadVideos();
                        lastRefresh.set(now);
                    }
                }
            }
            return cached;
        }

        private List<VideoCandidate> loadVideos() {
            String url = "jdbc:mysql://" + params.get("mysql-host", "127.0.0.1") + ":"
                    + params.getInt("mysql-port", 3306) + "/"
                    + params.get("mysql-database", "nova")
                    + "?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai";
            String sql = "SELECT video_code, title, category, tags, visible_status, views_count, likes_count, comments_count, "
                    + "UNIX_TIMESTAMP(created_at) AS created_ts "
                    + "FROM videos "
                    + "WHERE status = 'PUBLISHED'";
            List<VideoCandidate> videos = new ArrayList<>();
            try (Connection connection = DriverManager.getConnection(
                    url,
                    params.get("mysql-user", "flink_cdc"),
                    params.get("mysql-password", "flink_cdc_123"));
                 Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery(sql)) {
                while (rs.next()) {
                    videos.add(new VideoCandidate(
                            rs.getString("video_code"),
                            rs.getString("title"),
                            rs.getString("category"),
                            parseVideoTags(rs.getString("tags"), rs.getString("category")),
                            "1".equals(rs.getString("visible_status")) ? "private" : "public",
                            rs.getLong("views_count"),
                            rs.getLong("likes_count"),
                            rs.getLong("comments_count"),
                            rs.getLong("created_ts")));
                }
            } catch (Exception exception) {
                exception.printStackTrace();
            }
            return videos;
        }
    }

    /**
     * 统一后的用户兴趣事件。
     * 不管输入是行为日志还是兴趣标签更新，后续召回只关心用户、兴趣标签和触发来源。
     */
    static final class UserInterestEvent {
        final String userId;
        final List<String> tags;
        final String triggerVideoId;
        final String behaviorType;

        UserInterestEvent(String userId, List<String> tags, String triggerVideoId, String behaviorType) {
            this.userId = userId;
            this.tags = tags;
            this.triggerVideoId = triggerVideoId;
            this.behaviorType = behaviorType;
        }

        static UserInterestEvent fromBehaviorJson(String behaviorJson, UserInterestLookup lookup, boolean ignoreExposure) throws Exception {
            // 后端写入 Kafka 的消息保持 op + after 的结构，便于多条 Flink 链路复用。
            JsonNode root = MAPPER.readTree(behaviorJson);
            String op = root.path("op").asText();
            JsonNode after = root.path("after");
            if ("d".equals(op) || after.isMissingNode() || after.isNull()) {
                return null;
            }
            String table = root.path("table").asText("");
            String eventType = root.path("event_type").asText("");
            if ("users".equalsIgnoreCase(table) || "interest_tags_update".equalsIgnoreCase(eventType)) {
                // 用户修改兴趣标签时，直接使用事件里的新标签触发召回。
                String rawUserId = coalesce(after, "user_code", "user_id");
                if (rawUserId == null) {
                    return null;
                }
                String userId = hasText(after.path("user_code").asText(null)) ? rawUserId : lookup.userCode(rawUserId);
                List<String> tags = parseEventTags(after);
                if (tags.isEmpty()) {
                    tags = lookup.interestTags(userId);
                }
                return new UserInterestEvent(userId, tags, null, "interest_tags_update");
            }
            String behaviorType = after.path("behavior_type").asText("");
            if (ignoreExposure && "exposure".equalsIgnoreCase(behaviorType)) {
                return null;
            }
            String rawUserId = coalesce(after, "user_code", "user_id");
            if (rawUserId == null) {
                return null;
            }
            // 普通行为日志会把用户画像标签和本次视频标签合并，形成更完整的兴趣集合。
            String userId = hasText(after.path("user_code").asText(null)) ? rawUserId : lookup.userCode(rawUserId);
            LinkedHashSet<String> tags = new LinkedHashSet<>(lookup.interestTags(userId));
            String tagName = coalesce(after, "tag_name", "category");
            if (tagName != null) {
                tags.add(tagName);
            }
            return new UserInterestEvent(
                    userId,
                    new ArrayList<>(tags),
                    coalesce(after, "video_code", "video_id"),
                    behaviorType);
        }
    }

    private static List<String> parseEventTags(JsonNode after) {
        // nova_user_tag_events 中优先使用数组 tags；老字段 interest_tags 仍兼容 a|b|c 格式。
        JsonNode tagsNode = after.path("tags");
        if (tagsNode.isArray()) {
            LinkedHashSet<String> tags = new LinkedHashSet<>();
            for (JsonNode tag : tagsNode) {
                if (hasText(tag.asText())) {
                    tags.add(tag.asText().trim());
                }
            }
            return new ArrayList<>(tags);
        }
        return parsePipeTags(after.path("interest_tags").asText(""));
    }

    /**
     * 单个视频候选。
     * 召回打分只需要视频 id、标题、类别、标签、可见性、热度和发布时间。
     */
    static final class VideoCandidate {
        final String videoId;
        final String title;
        final String category;
        final List<String> tags;
        final String visibility;
        final long views;
        final long likes;
        final long comments;
        final long createdTs;

        VideoCandidate(
                String videoId,
                String title,
                String category,
                List<String> tags,
                String visibility,
                long views,
                long likes,
                long comments,
                long createdTs
        ) {
            this.videoId = videoId;
            this.title = title;
            this.category = category;
            this.tags = tags;
            this.visibility = visibility;
            this.views = views;
            this.likes = likes;
            this.comments = comments;
            this.createdTs = createdTs;
        }
    }

    /**
     * 输出给 Kafka 和 Redis 的召回 item。
     */
    public static final class RecallItem {
        public final String videoId;
        public final String title;
        public final String reason;
        public final double score;
        public final List<String> matchedTags;

        RecallItem(String videoId, String title, String reason, double score, List<String> matchedTags) {
            this.videoId = videoId;
            this.title = title;
            this.reason = reason;
            this.score = score;
            this.matchedTags = matchedTags;
        }

        static RecallItem from(UserInterestEvent event, VideoCandidate video) {
            // 标签交集越多，说明用户兴趣和视频内容越接近。
            Set<String> matched = new LinkedHashSet<>(event.tags);
            matched.retainAll(video.tags);
            if (event.tags.contains(video.category)) {
                matched.add(video.category);
            }
            if (matched.isEmpty()) {
                return new RecallItem(video.videoId, video.title, "no matched tags", 0.0, Collections.emptyList());
            }
            // 分数由三部分组成：标签匹配度 + 视频热度 + 新鲜度。
            double tagScore = matched.size() * 20.0;
            double heatScore = Math.log1p(video.views) * 0.8 + Math.log1p(video.likes * 3 + video.comments * 2);
            double ageHours = Math.max(1, (Instant.now().getEpochSecond() - video.createdTs) / 3600.0);
            double freshness = 8.0 / Math.sqrt(ageHours);
            double score = tagScore + heatScore + freshness;
            return new RecallItem(video.videoId, video.title, "matched tags " + matched, round(score), new ArrayList<>(matched));
        }
    }

    private static List<String> parsePipeTags(String raw) {
        if (raw == null || raw.trim().isEmpty()) {
            return Collections.emptyList();
        }
        List<String> tags = new ArrayList<>();
        for (String tag : raw.split("\\|")) {
            String safe = tag.trim();
            if (!safe.isEmpty() && !tags.contains(safe)) {
                tags.add(safe);
            }
        }
        return tags;
    }

    private static List<String> parseVideoTags(String rawJson, String category) {
        LinkedHashSet<String> tags = new LinkedHashSet<>();
        if (category != null && !category.trim().isEmpty()) {
            tags.add(category.trim());
        }
        try {
            List<String> parsed = MAPPER.readValue(rawJson == null ? "[]" : rawJson, new TypeReference<List<String>>() {
            });
            parsed.stream().filter(tag -> tag != null && !tag.trim().isEmpty()).map(String::trim).forEach(tags::add);
        } catch (Exception ignored) {
        }
        return new ArrayList<>(tags);
    }

    private static String coalesce(JsonNode node, String... fields) {
        for (String field : fields) {
            JsonNode value = node.path(field);
            if (!value.isMissingNode() && !value.isNull() && hasText(value.asText())) {
                return value.asText().trim();
            }
        }
        return null;
    }

    private static boolean hasText(String value) {
        return value != null && !value.trim().isEmpty();
    }

    private static double round(double value) {
        return Math.round(value * 10000.0) / 10000.0;
    }
}
