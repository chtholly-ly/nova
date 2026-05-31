package com.example.nova.flink.mmoe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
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
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * 实时增量训练特征作业。
 *
 * 这条链路把实时新增行为加工成 MMoE 增量训练样本：
 *
 * MySQL CDC -> flatMap 解析新增行 -> filter 清洗 -> RichMap 构造实时特征
 * -> Kafka Sink 输出逐条样本 -> TumblingProcessingTimeWindow 聚合小批量
 * -> Redis Sink 写入 task:todo，触发 Python train_worker.py 增量微调。
 */
public class MmoeRealtimeFeatureJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String SEP = "\001";

    public static void main(String[] args) throws Exception {
        // 1. 读取 Flink Web UI 或命令行传入的参数。
        ParameterTool params = ParameterTool.fromArgs(args);

        // 2. 创建 Flink Streaming 执行环境，并开启 checkpoint。
        // 这里是实时任务，会持续监听新增数据，不是一次性批处理。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(params.getLong("checkpoint-ms", 10_000L));
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        // 3. Source 算子：通过 MySQL CDC 监听 mmoe_interactions_1000 的新增行。
        // startup-mode=latest 时只消费任务启动后的新数据，适合演示实时增量训练。
        MySqlSource<String> source = MySqlSource.<String>builder()
                .hostname(params.get("mysql-host", "192.168.88.1"))
                .port(params.getInt("mysql-port", 3306))
                .databaseList(params.get("mysql-database", "flink-video"))
                .tableList(params.get("mysql-database", "flink-video") + "." + params.get("mysql-table", "mmoe_interactions_1000"))
                .username(params.get("mysql-user", "root"))
                .password(params.get("mysql-password", ""))
                .deserializer(new JsonDebeziumDeserializationSchema())
                .startupOptions(startupOptions(params.get("startup-mode", "latest")))
                .build();

        // 4. 主样本流：
        // flatMap 解析 CDC JSON，filter 过滤脏数据，RichMap 补齐统计特征并生成 sampleLine。
        DataStream<SampleEvent> samples = env.fromSource(source, WatermarkStrategy.noWatermarks(), "mysql-cdc-mmoe-interactions-1000")
                .flatMap(new CdcInteractionParser(params))
                .name("parse-cdc-mmoe-interaction")
                .filter(new ValidInteraction())
                .name("filter-valid-interaction")
                .map(new RealtimeFeatureBuilder(params))
                .name("build-realtime-mmoe-sample");

        // 5. Kafka Sink：把每一条实时训练样本写入 nova_mmoe_train_samples。
        // 这个 topic 用于演示和排查，可以看到 Flink 实时构造出的 sampleLine。
        samples.map(new SampleEventJson())
                .name("serialize-sample-for-kafka")
                .sinkTo(kafkaSink(params))
                .name("kafka-mmoe-train-samples");

        // 6. 滚动窗口：按处理时间聚合一小批实时样本。
        // 到达 min-window-samples 后，组装成一个 Redis 训练任务，交给 Python 增量微调。
        samples.windowAll(TumblingProcessingTimeWindows.of(Time.seconds(params.getInt("window-seconds", 20))))
                .apply(new TrainingTaskWindow(params))
                .name("window-20s-build-redis-training-task")
                .filter(value -> value != null && !value.trim().isEmpty())
                .addSink(new RedisTaskSink(params))
                .name("redis-incremental-training-task");

        // 7. 启动作业。提交后会常驻运行，持续监听新增交互样本。
        env.execute("nova-mmoe-realtime-feature-training");
    }

    private static StartupOptions startupOptions(String mode) {
        if ("initial".equalsIgnoreCase(mode)) {
            return StartupOptions.initial();
        }
        if ("earliest".equalsIgnoreCase(mode)) {
            return StartupOptions.earliest();
        }
        return StartupOptions.latest();
    }

    private static KafkaSink<String> kafkaSink(ParameterTool params) {
        String topic = params.get("kafka-topic", "nova_mmoe_train_samples");
        Properties producerConfig = new Properties();
        producerConfig.setProperty("acks", params.get("kafka-acks", "1"));
        producerConfig.setProperty("linger.ms", params.get("kafka-linger-ms", "0"));
        producerConfig.setProperty("retries", params.get("kafka-retries", "3"));
        return KafkaSink.<String>builder()
                .setBootstrapServers(params.get("kafka-bootstrap", "192.168.88.161:9092"))
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliverGuarantee(DeliveryGuarantee.NONE)
                .setKafkaProducerConfig(producerConfig)
                .build();
    }

    public static final class CdcInteractionParser extends org.apache.flink.api.common.functions.RichFlatMapFunction<String, Interaction> {
        // flatMap 算子：把 Debezium CDC JSON 解析成 Interaction。
        private final ParameterTool params;
        private boolean includeSnapshotRows;

        CdcInteractionParser(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) {
            includeSnapshotRows = params.getBoolean("include-snapshot-rows", false);
        }

        @Override
        public void flatMap(String cdcJson, Collector<Interaction> out) throws Exception {
            JsonNode root = MAPPER.readTree(cdcJson);
            String op = root.path("op").asText();
            if (!"c".equals(op) && !(includeSnapshotRows && "r".equals(op))) {
                return;
            }
            JsonNode after = root.path("after");
            if (after.isMissingNode() || after.isNull()) {
                return;
            }
            out.collect(Interaction.fromJson(after));
        }
    }

    public static final class ValidInteraction implements FilterFunction<Interaction> {
        // filter 算子：过滤缺少关键 ID 或播放时长异常的样本。
        // 这样 Python 训练时不会因为脏数据导致特征处理失败。
        @Override
        public boolean filter(Interaction value) {
            return value != null
                    && value.id > 0
                    && value.userId > 0
                    && value.pid > 0
                    && value.authorId > 0
                    && value.categoryId > 0
                    && value.duration > 0
                    && value.watchTime >= 0
                    && value.watchTime <= value.duration;
        }
    }

    public static final class RealtimeFeatureBuilder extends RichMapFunction<Interaction, SampleEvent> {
        // RichMap 算子：实时构造 MMoE 训练样本。
        // open 阶段先加载基线统计特征；map 阶段对每条新增行为补齐特征并更新状态。
        private final ParameterTool params;
        private transient Map<Long, Stat> authorStats;
        private transient Map<Long, Stat> categoryStats;
        private transient Map<Long, Stat> userStats;
        private transient Map<Long, Category> categories;

        RealtimeFeatureBuilder(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            // 这些 Map 是算子本地状态，用于维护作者、分类、用户三个维度的平滑 CTR/点赞率。
            authorStats = new HashMap<>();
            categoryStats = new HashMap<>();
            userStats = new HashMap<>();
            categories = new HashMap<>();
            // 作业启动时预热一批历史数据，让实时特征不是从 0 开始计算。
            loadBaseline();
        }

        @Override
        public SampleEvent map(Interaction row) {
            // 1. 先从分类维表缓存中补齐分类名称。
            Category category = categories.get(row.categoryId);
            if (category != null) {
                row.categoryNameEn = safe(category.categoryNameEn);
                row.categoryNameCn = safe(category.categoryNameCn);
            }

            // 2. 将原始行为转换成模型样本，并填入当前时刻的统计特征。
            Sample sample = Sample.from(row);
            sample.authorSmoothedCtr = stat(authorStats, row.authorId).ctr();
            sample.authorSmoothedLike = stat(authorStats, row.authorId).likeRate();
            sample.categorySmoothedCtr = stat(categoryStats, row.categoryId).ctr();
            sample.categorySmoothedLike = stat(categoryStats, row.categoryId).likeRate();
            sample.userSmoothedCtr = stat(userStats, row.userId).ctr();
            sample.hourGender = sample.pHour + "_" + safe(sample.gender);
            sample.genderCategory = safe(sample.gender) + "_" + sample.categoryId;
            sample.generatedAt = Instant.now().toString();

            // 3. 当前样本生成之后，再把本次行为加入统计状态。
            // 这样下一条样本就能使用更新后的实时统计特征。
            stat(authorStats, row.authorId).add(row);
            stat(categoryStats, row.categoryId).add(row);
            stat(userStats, row.userId).add(row);

            // 4. sample.toLine() 会输出和全量训练一致的 \001 分隔特征行。
            return new SampleEvent(sample, sample.toLine());
        }

        private void loadBaseline() throws Exception {
            // 从 MySQL 加载分类维表和前 baseline-id 条历史样本，初始化实时统计特征。
            Class.forName("com.mysql.cj.jdbc.Driver");
            try (Connection connection = DriverManager.getConnection(defaultMysqlUrl(params), params.get("mysql-user", "root"), params.get("mysql-password", ""));
                 Statement statement = connection.createStatement()) {
                loadCategories(statement);
                loadStats(statement);
            }
        }

        private void loadCategories(Statement statement) throws Exception {
            // 分类维表只是增强特征，加载失败时仍可用 unknown 兜底。
            String table = params.get("mysql-category-table", "mmoe_categories");
            try (ResultSet rs = statement.executeQuery("SELECT category_id, category_name_cn, category_name_en FROM " + table)) {
                while (rs.next()) {
                    Category category = new Category();
                    category.categoryId = rs.getLong("category_id");
                    category.categoryNameCn = rs.getString("category_name_cn");
                    category.categoryNameEn = rs.getString("category_name_en");
                    categories.put(category.categoryId, category);
                }
            } catch (Exception ignored) {
                // Categories are an enrichment only; missing dimension data falls back to "unknown".
            }
        }

        private void loadStats(Statement statement) throws Exception {
            // 使用历史样本预热作者、分类、用户统计值，避免实时任务刚启动时特征全是默认值。
            String table = params.get("mysql-table", "mmoe_interactions_1000");
            long baselineId = params.getLong("baseline-id", 1000L);
            String sql = "SELECT id, user_id, pid, author_id, category_id, category_level, parent_id, root_id,"
                    + " exposed_time, author_fans_count, watch_time, duration, cvm_like, click, comment,"
                    + " follow, collect, forward, hate, tag_name, title, p_hour, p_date, gender, age,"
                    + " mod_price, fre_city, fre_community_type, fre_city_level"
                    + " FROM " + table + " WHERE id <= " + baselineId;
            try (ResultSet rs = statement.executeQuery(sql)) {
                while (rs.next()) {
                    Interaction row = Interaction.fromResultSet(rs);
                    stat(authorStats, row.authorId).add(row);
                    stat(categoryStats, row.categoryId).add(row);
                    stat(userStats, row.userId).add(row);
                }
            }
        }
    }

    public static final class TrainingTaskWindow implements AllWindowFunction<SampleEvent, String, TimeWindow> {
        // 滚动窗口算子：把窗口内的 sampleLine 聚合成一次增量训练任务。
        // Python worker 会优先读取任务里的 sampleLines 做真实 MMoE 微调。
        private final ParameterTool params;
        private long sequence;

        TrainingTaskWindow(ParameterTool params) {
            this.params = params;
        }

        @Override
        public void apply(TimeWindow window, Iterable<SampleEvent> values, Collector<String> out) throws Exception {
            // 收集当前窗口内的所有实时训练样本。
            List<String> sampleLines = new ArrayList<>();
            long startSampleId = 0L;
            long endSampleId = 0L;
            for (SampleEvent event : values) {
                if (startSampleId == 0L) {
                    startSampleId = event.sample.id;
                }
                endSampleId = event.sample.id;
                sampleLines.add(event.sampleLine);
            }
            int minSamples = params.getInt("min-window-samples", 4);
            if (sampleLines.size() < minSamples) {
                // 样本太少时不触发训练，避免频繁微调造成模型不稳定。
                return;
            }
            sequence++;
            // 训练任务只保存 sampleLines 和窗口元数据，不直接在 Flink 中训练模型。
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("taskId", "mmoe-realtime-" + System.currentTimeMillis() + "-" + sequence);
            payload.put("type", "incremental_finetune");
            payload.put("status", "TODO");
            payload.put("trigger", "flink_mysql_cdc_mmoe_interactions_1000");
            payload.put("windowType", "tumbling_processing_time");
            payload.put("windowSeconds", params.getInt("window-seconds", 20));
            payload.put("windowStart", Instant.ofEpochMilli(window.getStart()).toString());
            payload.put("windowEnd", Instant.ofEpochMilli(window.getEnd()).toString());
            payload.put("eventCount", sampleLines.size());
            payload.put("startSampleId", startSampleId);
            payload.put("endSampleId", endSampleId);
            payload.put("sampleLineFormat", "mmoe_full_feature_v1");
            payload.put("sampleLines", sampleLines);
            payload.put("kafkaSampleTopic", params.get("kafka-topic", "nova_mmoe_train_samples"));
            payload.put("createdAt", Instant.now().toString());
            out.collect(MAPPER.writeValueAsString(payload));
        }
    }

    public static final class RedisTaskSink extends RichSinkFunction<String> {
        // Redis Sink：把窗口任务写入 task:todo。
        // Python train_worker.py 使用 BLPOP 监听这个队列。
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
            // rpush 进入待训练队列；task:last:todo 用于调试查看最近一次任务。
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

    public static final class SampleEventJson implements MapFunction<SampleEvent, String> {
        // map 算子：把 SampleEvent 序列化成 Kafka 消息，便于在 Kafka 工具中查看实时样本。
        @Override
        public String map(SampleEvent event) throws Exception {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("type", "mmoe_train_sample");
            payload.put("source", "flink_mysql_cdc");
            payload.put("table", "mmoe_interactions_1000");
            payload.put("sampleId", event.sample.id);
            payload.put("userId", event.sample.userId);
            payload.put("pid", event.sample.pid);
            payload.put("split", event.sample.testSplit() ? "test" : "train");
            payload.put("sampleLineFormat", "mmoe_full_feature_v1");
            payload.put("sampleLine", event.sampleLine);
            payload.put("generatedAt", event.sample.generatedAt);
            return MAPPER.writeValueAsString(payload);
        }
    }

    public static final class Interaction implements Serializable {
        // CDC 解析后的交互行为对象，对应 MMoE 数据集中的用户、视频、行为和画像字段。
        public long id;
        public long userId;
        public long pid;
        public long authorId;
        public long categoryId;
        public int categoryLevel;
        public long parentId;
        public long rootId;
        public long exposedTime;
        public long authorFansCount;
        public double watchTime;
        public double duration;
        public int cvmLike;
        public int click;
        public int comment;
        public int follow;
        public int collect;
        public int forward;
        public int hate;
        public String tagName;
        public String title;
        public int pHour;
        public int pDate;
        public String gender;
        public int age;
        public double modPrice;
        public String freCity;
        public String freCommunityType;
        public String freCityLevel;
        public String categoryNameCn;
        public String categoryNameEn;

        public static Interaction fromJson(JsonNode node) {
            // 从 Debezium 的 after 节点中读取字段。
            Interaction row = new Interaction();
            row.id = longField(node, "id");
            row.userId = longField(node, "user_id");
            row.pid = longField(node, "pid");
            row.authorId = longField(node, "author_id");
            row.categoryId = longField(node, "category_id");
            row.categoryLevel = intField(node, "category_level");
            row.parentId = longField(node, "parent_id");
            row.rootId = longField(node, "root_id");
            row.exposedTime = longField(node, "exposed_time");
            row.authorFansCount = longField(node, "author_fans_count");
            row.watchTime = doubleField(node, "watch_time");
            row.duration = doubleField(node, "duration");
            row.cvmLike = intField(node, "cvm_like");
            row.click = intField(node, "click");
            row.comment = intField(node, "comment");
            row.follow = intField(node, "follow");
            row.collect = intField(node, "collect");
            row.forward = intField(node, "forward");
            row.hate = intField(node, "hate");
            row.tagName = textField(node, "tag_name");
            row.title = textField(node, "title");
            row.pHour = intField(node, "p_hour");
            row.pDate = intField(node, "p_date");
            row.gender = textField(node, "gender");
            row.age = intField(node, "age");
            row.modPrice = doubleField(node, "mod_price");
            row.freCity = textField(node, "fre_city");
            row.freCommunityType = textField(node, "fre_community_type");
            row.freCityLevel = textField(node, "fre_city_level");
            return row;
        }

        public static Interaction fromResultSet(ResultSet rs) throws Exception {
            // 从 MySQL 历史样本中读取字段，用于基线统计预热。
            Interaction row = new Interaction();
            row.id = rs.getLong("id");
            row.userId = rs.getLong("user_id");
            row.pid = rs.getLong("pid");
            row.authorId = rs.getLong("author_id");
            row.categoryId = rs.getLong("category_id");
            row.categoryLevel = rs.getInt("category_level");
            row.parentId = rs.getLong("parent_id");
            row.rootId = rs.getLong("root_id");
            row.exposedTime = rs.getLong("exposed_time");
            row.authorFansCount = rs.getLong("author_fans_count");
            row.watchTime = rs.getDouble("watch_time");
            row.duration = rs.getDouble("duration");
            row.cvmLike = rs.getInt("cvm_like");
            row.click = rs.getInt("click");
            row.comment = rs.getInt("comment");
            row.follow = rs.getInt("follow");
            row.collect = rs.getInt("collect");
            row.forward = rs.getInt("forward");
            row.hate = rs.getInt("hate");
            row.tagName = rs.getString("tag_name");
            row.title = rs.getString("title");
            row.pHour = rs.getInt("p_hour");
            row.pDate = rs.getInt("p_date");
            row.gender = rs.getString("gender");
            row.age = rs.getInt("age");
            row.modPrice = rs.getDouble("mod_price");
            row.freCity = rs.getString("fre_city");
            row.freCommunityType = rs.getString("fre_community_type");
            row.freCityLevel = rs.getString("fre_city_level");
            return row;
        }
    }

    public static final class SampleEvent implements Serializable {
        public final Sample sample;
        public final String sampleLine;

        SampleEvent(Sample sample, String sampleLine) {
            this.sample = sample;
            this.sampleLine = sampleLine;
        }
    }

    public static final class Category implements Serializable {
        public long categoryId;
        public String categoryNameCn;
        public String categoryNameEn;
    }

    public static final class Stat implements Serializable {
        // 一个简单的实时统计状态，维护 count/click/like 并计算平滑 CTR 和点赞率。
        public long count;
        public long click;
        public long like;

        public void add(Interaction value) {
            count++;
            click += value.click;
            like += value.cvmLike;
        }

        public double ctr() {
            return (click + 1.0) / (count + 2.0);
        }

        public double likeRate() {
            return (like + 1.0) / (count + 2.0);
        }
    }

    public static final class Sample implements Serializable {
        // MMoE 训练样本对象，最终会转成与全量训练一致的 sampleLine。
        public long id;
        public long userId;
        public long pid;
        public long authorId;
        public long categoryId;
        public int categoryLevel;
        public long parentId;
        public long rootId;
        public long exposedTime;
        public long authorFansCount;
        public double watchTime;
        public double duration;
        public int cvmLike;
        public int click;
        public int comment;
        public int follow;
        public int collect;
        public int forward;
        public int hate;
        public String tagName;
        public String title;
        public int pHour;
        public int pDate;
        public String gender;
        public int age;
        public double modPrice;
        public String freCity;
        public String freCommunityType;
        public String freCityLevel;
        public String categoryNameEn;
        public double authorSmoothedCtr;
        public double authorSmoothedLike;
        public double categorySmoothedCtr;
        public double categorySmoothedLike;
        public double userSmoothedCtr;
        public String hourGender;
        public String genderCategory;
        public String generatedAt;

        public static Sample from(Interaction row) {
            Sample sample = new Sample();
            sample.id = row.id;
            sample.userId = row.userId;
            sample.pid = row.pid;
            sample.authorId = row.authorId;
            sample.categoryId = row.categoryId;
            sample.categoryLevel = row.categoryLevel;
            sample.parentId = row.parentId;
            sample.rootId = row.rootId;
            sample.exposedTime = row.exposedTime;
            sample.authorFansCount = row.authorFansCount;
            sample.watchTime = row.watchTime;
            sample.duration = row.duration;
            sample.cvmLike = row.cvmLike;
            sample.click = row.click;
            sample.comment = row.comment;
            sample.follow = row.follow;
            sample.collect = row.collect;
            sample.forward = row.forward;
            sample.hate = row.hate;
            sample.tagName = safe(row.tagName);
            sample.title = safe(row.title);
            sample.pHour = row.pHour;
            sample.pDate = row.pDate;
            sample.gender = safe(row.gender);
            sample.age = row.age;
            sample.modPrice = row.modPrice;
            sample.freCity = safe(row.freCity);
            sample.freCommunityType = safe(row.freCommunityType);
            sample.freCityLevel = safe(row.freCityLevel);
            sample.categoryNameEn = safe(row.categoryNameEn);
            return sample;
        }

        public boolean testSplit() {
            // 与全量训练保持一致的稳定切分规则。
            return id % 5 == 0;
        }

        public String toLine() {
            // 输出字段顺序必须和 Python train_worker.py 的 SAMPLE_FIELDS 保持一致。
            return join(
                    id, userId, pid, authorId, categoryId, categoryLevel, parentId, rootId,
                    exposedTime, authorFansCount, round(watchTime), round(duration),
                    cvmLike, click, comment, follow, collect, forward, hate,
                    tagName, title, pHour, pDate, gender, age, round(modPrice),
                    freCity, freCommunityType, freCityLevel, categoryNameEn,
                    round(authorSmoothedCtr), round(authorSmoothedLike),
                    round(categorySmoothedCtr), round(categorySmoothedLike),
                    round(userSmoothedCtr), hourGender, genderCategory,
                    testSplit() ? "test" : "train", generatedAt
            );
        }
    }

    private static Stat stat(Map<Long, Stat> stats, long key) {
        Stat value = stats.get(key);
        if (value == null) {
            value = new Stat();
            stats.put(key, value);
        }
        return value;
    }

    private static long longField(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (value.isMissingNode() || value.isNull()) {
            return 0L;
        }
        if (value.isNumber()) {
            return value.asLong();
        }
        try {
            return Long.parseLong(value.asText());
        } catch (Exception ignored) {
            return 0L;
        }
    }

    private static int intField(JsonNode node, String field) {
        return (int) longField(node, field);
    }

    private static double doubleField(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (value.isMissingNode() || value.isNull()) {
            return 0.0;
        }
        if (value.isNumber()) {
            return value.asDouble();
        }
        try {
            return Double.parseDouble(value.asText());
        } catch (Exception ignored) {
            return 0.0;
        }
    }

    private static String textField(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (value.isMissingNode() || value.isNull() || "\\N".equals(value.asText())) {
            return "";
        }
        return value.asText().trim();
    }

    private static String safe(String value) {
        return value == null || value.trim().isEmpty() ? "unknown" : value.trim();
    }

    private static String join(Object... values) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                builder.append(SEP);
            }
            builder.append(values[i] == null ? "" : String.valueOf(values[i]).replace(SEP, " "));
        }
        return builder.toString();
    }

    private static String round(double value) {
        return String.format(Locale.US, "%.6f", value);
    }

    private static String defaultMysqlUrl(ParameterTool params) {
        String host = params.get("mysql-host", "192.168.88.1");
        String port = params.get("mysql-port", "3306");
        String database = params.get("mysql-database", "flink-video");
        return "jdbc:mysql://" + host + ":" + port + "/" + database
                + "?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&characterEncoding=utf8";
    }
}
