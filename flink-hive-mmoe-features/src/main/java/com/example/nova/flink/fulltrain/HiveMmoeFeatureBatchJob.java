package com.example.nova.flink.fulltrain;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;

import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

public class HiveMmoeFeatureBatchJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String input = params.get("input", "hdfs:///user/hive/warehouse/nova.db/ods_behavior_logs_csv");
        String output = trimSlash(params.get("output", "hdfs:///user/nova/full_train/mmoe"));
        String dt = params.get("dt", LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE));
        boolean mock = params.getBoolean("mock", true);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        DataStream<BehaviorLog> logs = behaviorSource(env, params, input, mock)
                .filter(BehaviorLog::valid)
                .name("filter-valid-behavior-logs");

        logs.map(UserFeature::from)
                .keyBy(feature -> feature.userId)
                .reduce(UserFeature::merge)
                .map(UserFeature::toLine)
                .writeAsText(output + "/ads_user_embedding/dt=" + dt, FileSystem.WriteMode.OVERWRITE)
                .name("write-mock-user-embedding");

        logs.map(ItemFeature::from)
                .keyBy(feature -> feature.videoId)
                .reduce(ItemFeature::merge)
                .map(ItemFeature::toLine)
                .writeAsText(output + "/ads_item_embedding/dt=" + dt, FileSystem.WriteMode.OVERWRITE)
                .name("write-mock-item-embedding");

        logs.map(TrainingSample::from)
                .map(TrainingSample::toLine)
                .writeAsText(output + "/dws_mmoe_train_samples/dt=" + dt, FileSystem.WriteMode.OVERWRITE)
                .name("write-mock-mmoe-train-samples");

        env.fromElements(TrainingTask.full(params, output, dt, mock).toJson())
                .addSink(new RedisTaskSink(params))
                .name("redis-full-training-task");

        env.execute("nova-hive-mmoe-full-feature-batch");
    }

    private static DataStream<BehaviorLog> behaviorSource(
            StreamExecutionEnvironment env,
            ParameterTool params,
            String input,
            boolean mock
    ) {
        if (mock) {
            return env.fromCollection(mockLogs(params.getInt("mock-rows", 200)));
        }
        return env.readTextFile(input)
                .name("read-hive-ods-behavior-logs")
                .map(BehaviorLog::parse)
                .name("parse-hive-ods-behavior-logs");
    }

    private static List<BehaviorLog> mockLogs(int rows) {
        List<BehaviorLog> logs = new ArrayList<>();
        int count = Math.max(20, rows);
        String[] tags = {"food", "game", "music", "study", "movie", "travel", "sport", "tech"};
        String[] scenes = {"home", "detail", "search", "recommend"};
        for (int i = 1; i <= count; i++) {
            BehaviorLog log = new BehaviorLog();
            log.id = i;
            log.userId = 1000 + (i % 40);
            log.userCode = "u" + log.userId;
            log.videoId = 2000 + (i % 80);
            log.videoCode = "v" + log.videoId;
            log.behaviorType = i % 9 == 0 ? "like" : "play";
            log.watchTime = 5 + (i % 90);
            log.duration = 30 + (i % 120);
            log.click = i % 3 == 0 ? 1 : 0;
            log.like = i % 9 == 0 ? 1 : 0;
            log.collect = i % 17 == 0 ? 1 : 0;
            log.comment = i % 23 == 0 ? 1 : 0;
            log.forward = i % 29 == 0 ? 1 : 0;
            log.hate = i % 97 == 0 ? 1 : 0;
            log.categoryId = String.valueOf(10 + (i % 12));
            log.tagName = tags[i % tags.length];
            log.scene = scenes[i % scenes.length];
            log.source = "flink_mock_full_train";
            logs.add(log);
        }
        return logs;
    }

    private static String trimSlash(String value) {
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }

    public static final class TrainingTask implements Serializable {
        public String taskId;
        public String type;
        public String model;
        public String trigger;
        public String dt;
        public boolean mockHive;
        public String hiveDatabase;
        public String sourceTable;
        public String userEmbeddingPath;
        public String itemEmbeddingPath;
        public String trainSamplesPath;
        public String createdAt;

        public static TrainingTask full(ParameterTool params, String output, String dt, boolean mock) {
            TrainingTask task = new TrainingTask();
            task.taskId = "full-mmoe-" + System.currentTimeMillis();
            task.type = "full_mmoe_training";
            task.model = "mmoe";
            task.trigger = "flink_batch_hive_mock_features";
            task.dt = dt;
            task.mockHive = mock;
            task.hiveDatabase = params.get("hive-database", "nova");
            task.sourceTable = params.get("source-table", "ods_behavior_logs_csv");
            task.userEmbeddingPath = output + "/ads_user_embedding/dt=" + dt;
            task.itemEmbeddingPath = output + "/ads_item_embedding/dt=" + dt;
            task.trainSamplesPath = output + "/dws_mmoe_train_samples/dt=" + dt;
            task.createdAt = Instant.now().toString();
            return task;
        }

        public String toJson() {
            return "{"
                    + quote("taskId") + ":" + quote(taskId) + ","
                    + quote("type") + ":" + quote(type) + ","
                    + quote("model") + ":" + quote(model) + ","
                    + quote("trigger") + ":" + quote(trigger) + ","
                    + quote("dt") + ":" + quote(dt) + ","
                    + quote("mockHive") + ":" + mockHive + ","
                    + quote("hiveDatabase") + ":" + quote(hiveDatabase) + ","
                    + quote("sourceTable") + ":" + quote(sourceTable) + ","
                    + quote("userEmbeddingPath") + ":" + quote(userEmbeddingPath) + ","
                    + quote("itemEmbeddingPath") + ":" + quote(itemEmbeddingPath) + ","
                    + quote("trainSamplesPath") + ":" + quote(trainSamplesPath) + ","
                    + quote("createdAt") + ":" + quote(createdAt)
                    + "}";
        }
    }

    public static final class RedisTaskSink extends RichSinkFunction<String> {
        private final ParameterTool params;
        private transient Jedis jedis;
        private String todoKey;

        public RedisTaskSink(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            jedis = new Jedis(params.get("redis-host", "127.0.0.1"), params.getInt("redis-port", 6379));
            String password = params.get("redis-password", "");
            if (!password.isEmpty()) {
                jedis.auth(password);
            }
            todoKey = params.get("task-todo-key", "task:full:todo");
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

    public static final class BehaviorLog implements Serializable {
        public long id;
        public long userId;
        public String userCode;
        public long videoId;
        public String videoCode;
        public String behaviorType;
        public String categoryId;
        public String tagName;
        public String scene;
        public String source;
        public double watchTime;
        public double duration;
        public int click;
        public int like;
        public int collect;
        public int comment;
        public int forward;
        public int hate;

        public static BehaviorLog parse(String line) {
            String[] parts = line == null ? new String[0] : line.split(",", -1);
            BehaviorLog log = new BehaviorLog();
            log.id = longAt(parts, 0);
            log.userId = longAt(parts, 2);
            log.userCode = textAt(parts, 3, "u" + log.userId);
            log.videoId = longAt(parts, 4);
            log.videoCode = textAt(parts, 5, "v" + log.videoId);
            log.behaviorType = textAt(parts, 8, "");
            log.watchTime = doubleAt(parts, 30);
            log.duration = doubleAt(parts, 31);
            log.click = intAt(parts, 33);
            log.like = intAt(parts, 32);
            log.comment = intAt(parts, 34);
            log.collect = intAt(parts, 36);
            log.forward = intAt(parts, 37);
            log.hate = intAt(parts, 38);
            log.categoryId = textAt(parts, 39, "");
            log.tagName = textAt(parts, 43, "");
            log.scene = textAt(parts, 47, "");
            log.source = textAt(parts, 48, "");
            return log;
        }

        public boolean valid() {
            return id > 0 && userId > 0 && videoId > 0;
        }
    }

    public static final class UserFeature implements Serializable {
        public long userId;
        public String userCode;
        public long behaviorCount;
        public long clickCount;
        public long likeCount;
        public long collectCount;
        public long commentCount;
        public long forwardCount;
        public long hateCount;
        public double watchTimeSum;
        public double durationSum;

        public static UserFeature from(BehaviorLog log) {
            UserFeature feature = new UserFeature();
            feature.userId = log.userId;
            feature.userCode = log.userCode;
            feature.add(log);
            return feature;
        }

        public UserFeature merge(UserFeature other) {
            behaviorCount += other.behaviorCount;
            clickCount += other.clickCount;
            likeCount += other.likeCount;
            collectCount += other.collectCount;
            commentCount += other.commentCount;
            forwardCount += other.forwardCount;
            hateCount += other.hateCount;
            watchTimeSum += other.watchTimeSum;
            durationSum += other.durationSum;
            return this;
        }

        private void add(BehaviorLog log) {
            behaviorCount++;
            clickCount += positive(log.click) || "play".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            likeCount += positive(log.like) || "like".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            collectCount += positive(log.collect) || "collect".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            commentCount += positive(log.comment) || "comment".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            forwardCount += positive(log.forward) || "share".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            hateCount += positive(log.hate) ? 1 : 0;
            watchTimeSum += Math.max(0, log.watchTime);
            durationSum += Math.max(0, log.duration);
        }

        public String toLine() {
            double avgWatch = safeDiv(watchTimeSum, behaviorCount);
            double avgDuration = safeDiv(durationSum, behaviorCount);
            String embedding = vector(
                    safeDiv(clickCount, behaviorCount),
                    safeDiv(likeCount, behaviorCount),
                    safeDiv(collectCount, behaviorCount),
                    safeDiv(commentCount, behaviorCount),
                    avgWatch,
                    avgDuration
            );
            return join(userId, userCode, behaviorCount, clickCount, likeCount, collectCount,
                    commentCount, forwardCount, hateCount, round(avgWatch), round(avgDuration),
                    embedding, Instant.now().toString());
        }
    }

    public static final class ItemFeature implements Serializable {
        public long videoId;
        public String videoCode;
        public long behaviorCount;
        public long clickCount;
        public long likeCount;
        public long collectCount;
        public long commentCount;
        public long forwardCount;
        public long hateCount;
        public double watchTimeSum;
        public double durationSum;

        public static ItemFeature from(BehaviorLog log) {
            ItemFeature feature = new ItemFeature();
            feature.videoId = log.videoId;
            feature.videoCode = log.videoCode;
            feature.add(log);
            return feature;
        }

        public ItemFeature merge(ItemFeature other) {
            behaviorCount += other.behaviorCount;
            clickCount += other.clickCount;
            likeCount += other.likeCount;
            collectCount += other.collectCount;
            commentCount += other.commentCount;
            forwardCount += other.forwardCount;
            hateCount += other.hateCount;
            watchTimeSum += other.watchTimeSum;
            durationSum += other.durationSum;
            return this;
        }

        private void add(BehaviorLog log) {
            behaviorCount++;
            clickCount += positive(log.click) || "play".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            likeCount += positive(log.like) || "like".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            collectCount += positive(log.collect) || "collect".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            commentCount += positive(log.comment) || "comment".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            forwardCount += positive(log.forward) || "share".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            hateCount += positive(log.hate) ? 1 : 0;
            watchTimeSum += Math.max(0, log.watchTime);
            durationSum += Math.max(0, log.duration);
        }

        public String toLine() {
            double avgWatch = safeDiv(watchTimeSum, behaviorCount);
            double avgDuration = safeDiv(durationSum, behaviorCount);
            String embedding = vector(
                    safeDiv(clickCount, behaviorCount),
                    safeDiv(likeCount, behaviorCount),
                    safeDiv(collectCount, behaviorCount),
                    safeDiv(commentCount, behaviorCount),
                    avgWatch,
                    avgDuration
            );
            return join(videoId, videoCode, behaviorCount, clickCount, likeCount, collectCount,
                    commentCount, forwardCount, hateCount, round(avgWatch), round(avgDuration),
                    embedding, Instant.now().toString());
        }
    }

    public static final class TrainingSample implements Serializable {
        public long userId;
        public String userCode;
        public long videoId;
        public String videoCode;
        public int clickLabel;
        public int likeLabel;
        public int collectLabel;
        public int commentLabel;
        public double watchTime;
        public double duration;
        public String categoryId;
        public String tagName;
        public String scene;
        public String source;
        public double sampleWeight;
        public String generatedAt;

        public static TrainingSample from(BehaviorLog log) {
            TrainingSample sample = new TrainingSample();
            sample.userId = log.userId;
            sample.userCode = log.userCode;
            sample.videoId = log.videoId;
            sample.videoCode = log.videoCode;
            sample.clickLabel = positive(log.click) || "play".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            sample.likeLabel = positive(log.like) || "like".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            sample.collectLabel = positive(log.collect) || "collect".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            sample.commentLabel = positive(log.comment) || "comment".equalsIgnoreCase(log.behaviorType) ? 1 : 0;
            sample.watchTime = Math.max(0, log.watchTime);
            sample.duration = Math.max(0, log.duration);
            sample.categoryId = log.categoryId;
            sample.tagName = log.tagName;
            sample.scene = log.scene;
            sample.source = log.source;
            sample.sampleWeight = 1.0 + sample.likeLabel * 2.0 + sample.collectLabel * 2.0 + sample.commentLabel;
            sample.generatedAt = Instant.now().toString();
            return sample;
        }

        public String toLine() {
            return join(userId, userCode, videoId, videoCode, clickLabel, likeLabel, collectLabel,
                    commentLabel, round(watchTime), round(duration), categoryId, tagName, scene,
                    source, round(sampleWeight), generatedAt);
        }
    }

    private static boolean positive(int value) {
        return value > 0;
    }

    private static long longAt(String[] parts, int index) {
        try {
            return Long.parseLong(textAt(parts, index, "0"));
        } catch (Exception ignored) {
            return 0L;
        }
    }

    private static int intAt(String[] parts, int index) {
        try {
            return Integer.parseInt(textAt(parts, index, "0"));
        } catch (Exception ignored) {
            return 0;
        }
    }

    private static double doubleAt(String[] parts, int index) {
        try {
            return Double.parseDouble(textAt(parts, index, "0"));
        } catch (Exception ignored) {
            return 0.0;
        }
    }

    private static String textAt(String[] parts, int index, String fallback) {
        if (index < 0 || index >= parts.length) {
            return fallback;
        }
        String value = parts[index] == null ? "" : parts[index].trim();
        return value.isEmpty() || "\\N".equals(value) ? fallback : value;
    }

    private static double safeDiv(double left, double right) {
        return right == 0 ? 0.0 : left / right;
    }

    private static String vector(double... values) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                builder.append('|');
            }
            builder.append(round(values[i]));
        }
        return builder.toString();
    }

    private static String quote(String value) {
        String text = value == null ? "" : value.replace("\\", "\\\\").replace("\"", "\\\"");
        return "\"" + text + "\"";
    }

    private static String join(Object... values) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                builder.append(',');
            }
            builder.append(values[i] == null ? "" : String.valueOf(values[i]).replace(',', ' '));
        }
        return builder.toString();
    }

    private static String round(double value) {
        return String.format(Locale.US, "%.6f", value);
    }
}
