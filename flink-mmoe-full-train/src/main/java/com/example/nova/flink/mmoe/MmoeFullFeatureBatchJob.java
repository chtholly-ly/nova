package com.example.nova.flink.mmoe;

import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.GroupReduceFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.DataSet;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.operators.DataSource;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.api.common.io.RichOutputFormat;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.io.IOException;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 离线/准离线 MMoE 全量训练特征作业。
 *
 * 这段 Flink Batch 负责把 Hive 历史样本加工成
 * Python MMoE 可以读取的训练集和测试集。
 *
 * HiveSource -> map 解析 -> filter 清洗 -> join 维表 -> groupBy/reduceGroup 统计特征
 * -> map 交叉特征 -> sink HDFS/MySQL -> Redis 触发 Python 全量训练。
 */
public class MmoeFullFeatureBatchJob {

    private static final String SEP = "\001";

    public static void main(String[] args) throws Exception {
        // 1. 读取 Flink Web UI 或命令行传入的参数，确定输入表、输出路径和训练日期分区。
        ParameterTool params = ParameterTool.fromArgs(args);
        int sampleLimit = params.getInt("sample-limit", 1000);
        String dt = params.get("dt", LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE));
        String interactionPath = params.get(
                "interaction-path",
                "hdfs:///user/hive/warehouse/nova_mmoe.db/mmoe_interactions"
        );
        String categoryPath = params.get(
                "category-path",
                "hdfs:///user/hive/warehouse/nova_mmoe.db/mmoe_categories"
        );
        String output = trimSlash(params.get("output", "hdfs:///user/nova_mmoe/flink/full_train"));
        String trainPath = output + "/dws_mmoe_train_samples/dt=" + dt;
        String testPath = output + "/dws_mmoe_test_samples/dt=" + dt;
        String trainFile = trainPath + "/part-00000";
        String testFile = testPath + "/part-00000";
        String mysqlSamplesTable = params.get("mysql-samples-table", "mmoe_flink_train_samples");

        // 2. 创建 Flink Batch 执行环境。这里使用 DataSet API，对 Hive/HDFS 上的历史数据做批处理。
        ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(params.getInt("parallelism", 1));
        env.getConfig().setGlobalJobParameters(params);

        // 3. Source 算子：读取 Hive 表在 HDFS 上的交互日志文件。
        // map 负责把 \001 分隔的文本行解析成 Interaction 对象，filter 负责过滤异常样本。
        DataSet<Interaction> interactions = env.readTextFile(interactionPath)
                .name("HiveSource-mmoe_interactions")
                .first(sampleLimit)
                .map(new ParseInteraction())
                .name("map-parse-interaction")
                .filter(new ValidInteraction())
                .name("filter-clean-interaction");

        // 4. Source + map 算子：读取视频分类维表，为后续 join 补齐 category_name_en 等特征。
        DataSet<Category> categories = env.readTextFile(categoryPath)
                .name("HiveSource-mmoe_categories")
                .map(new ParseCategory())
                .filter(category -> category != null && category.categoryId != 0)
                .name("map-parse-category");

        // 5. join 算子：按 category_id 关联交互表和分类维表，得到带分类名称的样本。
        DataSet<Interaction> enriched = interactions
                .leftOuterJoin(categories)
                .where("categoryId")
                .equalTo("categoryId")
                .with((interaction, category) -> {
                    if (category != null) {
                        interaction.categoryNameEn = safe(category.categoryNameEn);
                        interaction.categoryNameCn = safe(category.categoryNameCn);
                    }
                    return interaction;
                })
                .name("join-category-dim");

        // 6. groupBy + reduceGroup 算子：分别按作者、分类、用户聚合历史点击/点赞统计特征。
        // 这些统计值用于表达作者热度、分类热度和用户活跃偏好。
        DataSet<Stat> authorStats = enriched
                .groupBy("authorId")
                .reduceGroup(new BuildStats("author"))
                .name("groupBy-author-aggregate-ctr-like");

        DataSet<Stat> categoryStats = enriched
                .groupBy("categoryId")
                .reduceGroup(new BuildStats("category"))
                .name("groupBy-category-aggregate-ctr-like");

        DataSet<Stat> userStats = enriched
                .groupBy("userId")
                .reduceGroup(new BuildStats("user"))
                .name("groupBy-user-aggregate-ctr");

        // 7. map + join 算子：把基础样本、统计特征和交叉特征拼成 MMoE 完整训练样本。
        // 输出字段顺序需要和 Python full_train_worker.py / real_mmoe_finetune.py 保持一致。
        DataSet<Sample> samples = enriched
                .map(Sample::from)
                .name("map-build-base-sample")
                .leftOuterJoin(authorStats)
                .where("authorId")
                .equalTo("key")
                .with((sample, stat) -> {
                    if (stat != null) {
                        sample.authorSmoothedCtr = stat.ctr;
                        sample.authorSmoothedLike = stat.likeRate;
                    }
                    return sample;
                })
                .name("join-author-stats")
                .leftOuterJoin(categoryStats)
                .where("categoryId")
                .equalTo("key")
                .with((sample, stat) -> {
                    if (stat != null) {
                        sample.categorySmoothedCtr = stat.ctr;
                        sample.categorySmoothedLike = stat.likeRate;
                    }
                    return sample;
                })
                .name("join-category-stats")
                .leftOuterJoin(userStats)
                .where("userId")
                .equalTo("key")
                .with((sample, stat) -> {
                    if (stat != null) {
                        sample.userSmoothedCtr = stat.ctr;
                    }
                    return sample;
                })
                .name("join-user-stats")
                .map(new AddCrossFeatures())
                .name("map-hour-gender-gender-category");

        // 8. Sink 算子：按规则切分训练集和测试集，写入 HDFS 分区目录。
        // 这里不是创建 Hive 表，而是先生成 HDFS 数据文件，后续可手动挂载为 Hive 外部表。
        samples.filter(sample -> !sample.testSplit())
                .map(Sample::toLine)
                .writeAsText(trainFile, FileSystem.WriteMode.OVERWRITE)
                .name("sink-hive-train-samples");

        samples.filter(Sample::testSplit)
                .map(Sample::toLine)
                .writeAsText(testFile, FileSystem.WriteMode.OVERWRITE)
                .name("sink-hive-test-samples");

        // 9. 可选 MySQL Sink：把样本行额外写入 MySQL，便于本地调试或 Python 不方便读取 HDFS 时使用。
        if (params.getBoolean("mysql-sink-enabled", true)) {
            samples.output(new MysqlSampleOutputFormat(params, dt, mysqlSamplesTable))
                    .name("sink-mysql-mmoe-samples");
        }

        env.execute("nova-mmoe-full-feature-batch");

        // 10. Flink 任务完成后，把全量训练任务写入 Redis。
        // Python full_train_worker.py 会监听 task:full:todo，并读取 train/test 样本路径开始训练。
        pushRedisTask(params, dt, sampleLimit, trainPath, testPath, mysqlSamplesTable);
    }

    private static void pushRedisTask(ParameterTool params, String dt, int sampleLimit, String trainPath, String testPath, String mysqlSamplesTable) {
        // Redis 任务里只放元数据和样本路径，真正的大文件仍然保存在 HDFS/MySQL。
        String mysqlHost = params.get("mysql-host", "");
        String mysqlPort = params.get("mysql-port", "");
        String mysqlDatabase = params.get("mysql-database", "");
        String task = "{"
                + json("taskId") + ":" + json("full-mmoe-" + System.currentTimeMillis()) + ","
                + json("type") + ":" + json("full_mmoe_training") + ","
                + json("model") + ":" + json("mmoe") + ","
                + json("trigger") + ":" + json("flink_hive_mmoe_full_features") + ","
                + json("dt") + ":" + json(dt) + ","
                + json("sampleLimit") + ":" + sampleLimit + ","
                + json("trainSamplesPath") + ":" + json(trainPath) + ","
                + json("testSamplesPath") + ":" + json(testPath) + ","
                + json("mysqlSamplesTable") + ":" + json(mysqlSamplesTable) + ","
                + json("mysqlHost") + ":" + json(mysqlHost) + ","
                + json("mysqlPort") + ":" + json(mysqlPort) + ","
                + json("mysqlDatabase") + ":" + json(mysqlDatabase) + ","
                + json("createdAt") + ":" + json(Instant.now().toString())
                + "}";
        try (Jedis jedis = new Jedis(params.get("redis-host", "127.0.0.1"), params.getInt("redis-port", 6379))) {
            String password = params.get("redis-password", "");
            if (!password.trim().isEmpty()) {
                jedis.auth(password);
            }
            String todoKey = params.get("task-todo-key", "task:full:todo");
            jedis.rpush(todoKey, task);
            jedis.set("task:last:todo", task);
        }
    }

    public static final class MysqlSampleOutputFormat extends RichOutputFormat<Sample> {
        private final ParameterTool params;
        private final String dt;
        private final String table;
        private transient Connection connection;
        private transient PreparedStatement insertStatement;
        private transient List<Sample> buffer;
        private transient int batchSize;

        public MysqlSampleOutputFormat(ParameterTool params, String dt, String table) {
            this.params = params;
            this.dt = dt;
            this.table = table;
        }

        @Override
        public void configure(Configuration parameters) {
            this.batchSize = params.getInt("mysql-batch-size", 200);
        }

        @Override
        public void open(int taskNumber, int numTasks) throws IOException {
            try {
                Class.forName("com.mysql.cj.jdbc.Driver");
                String url = params.get("mysql-url", defaultMysqlUrl(params));
                connection = DriverManager.getConnection(
                        url,
                        params.get("mysql-user", "root"),
                        params.get("mysql-password", "")
                );
                connection.setAutoCommit(false);
                createTableIfNeeded();
                if (taskNumber == 0) {
                    try (PreparedStatement delete = connection.prepareStatement("DELETE FROM " + table + " WHERE dt = ?")) {
                        delete.setString(1, dt);
                        delete.executeUpdate();
                    }
                    connection.commit();
                }
                insertStatement = connection.prepareStatement(
                        "INSERT INTO " + table
                                + " (dt, split_name, sample_id, user_id, pid, click, cvm_like, sample_line, generated_at)"
                                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                );
                buffer = new ArrayList<>();
            } catch (Exception e) {
                throw new IOException("Open MySQL sink failed", e);
            }
        }

        @Override
        public void writeRecord(Sample sample) throws IOException {
            buffer.add(sample);
            if (buffer.size() >= batchSize) {
                try {
                    flush();
                } catch (Exception e) {
                    throw new IOException("Flush MySQL sink failed", e);
                }
            }
        }

        @Override
        public void close() throws IOException {
            try {
                flush();
                if (insertStatement != null) {
                    insertStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (Exception e) {
                throw new IOException("Close MySQL sink failed", e);
            }
        }

        private void createTableIfNeeded() throws Exception {
            // MySQL 样本表保存完整 sample_line，Python 可按 dt + split_name 读取 train/test。
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate(
                        "CREATE TABLE IF NOT EXISTS " + table + " ("
                                + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                                + "dt VARCHAR(16) NOT NULL,"
                                + "split_name VARCHAR(16) NOT NULL,"
                                + "sample_id BIGINT NOT NULL,"
                                + "user_id BIGINT NOT NULL,"
                                + "pid BIGINT NOT NULL,"
                                + "click TINYINT NOT NULL,"
                                + "cvm_like TINYINT NOT NULL,"
                                + "sample_line LONGTEXT NOT NULL,"
                                + "generated_at VARCHAR(64),"
                                + "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,"
                                + "KEY idx_dt_split (dt, split_name),"
                                + "KEY idx_user (user_id),"
                                + "KEY idx_pid (pid)"
                                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
                );
            }
            connection.commit();
        }

        private void flush() throws Exception {
            if (buffer == null || buffer.isEmpty()) {
                return;
            }
            for (Sample sample : buffer) {
                insertStatement.setString(1, dt);
                insertStatement.setString(2, sample.testSplit() ? "test" : "train");
                insertStatement.setLong(3, sample.id);
                insertStatement.setLong(4, sample.userId);
                insertStatement.setLong(5, sample.pid);
                insertStatement.setInt(6, sample.click);
                insertStatement.setInt(7, sample.cvmLike);
                insertStatement.setString(8, sample.toLine());
                insertStatement.setString(9, sample.generatedAt);
                insertStatement.addBatch();
            }
            insertStatement.executeBatch();
            connection.commit();
            buffer.clear();
        }
    }

    public static final class ParseInteraction implements MapFunction<String, Interaction> {
        // map 算子：文本行 -> 交互行为对象。
        @Override
        public Interaction map(String line) {
            return Interaction.parse(line);
        }
    }

    public static final class ParseCategory implements MapFunction<String, Category> {
        // map 算子：文本行 -> 分类维表对象。
        @Override
        public Category map(String line) {
            return Category.parse(line);
        }
    }

    public static final class ValidInteraction implements FilterFunction<Interaction> {
        // filter 算子：过滤缺少主键、视频、作者、分类或播放时长异常的脏样本。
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

    public static final class BuildStats implements GroupReduceFunction<Interaction, Stat> {
        // reduceGroup 算子：在每个 group 内计算平滑 CTR 和点赞率。
        private final String type;

        public BuildStats(String type) {
            this.type = type;
        }

        @Override
        public void reduce(Iterable<Interaction> values, Collector<Stat> out) {
            long key = 0;
            long count = 0;
            long click = 0;
            long like = 0;
            for (Interaction value : values) {
                if ("author".equals(type)) {
                    key = value.authorId;
                } else if ("category".equals(type)) {
                    key = value.categoryId;
                } else {
                    key = value.userId;
                }
                count++;
                click += value.click;
                like += value.cvmLike;
            }
            if (count > 0) {
                Stat stat = new Stat();
                stat.key = key;
                // 使用加一平滑，避免小样本下 CTR 或点赞率极端为 0/1。
                stat.ctr = (click + 1.0) / (count + 2.0);
                stat.likeRate = (like + 1.0) / (count + 2.0);
                out.collect(stat);
            }
        }
    }

    public static final class AddCrossFeatures extends RichMapFunction<Sample, Sample> {
        // RichMapFunction 可以在 open 中初始化批次级字段，再在 map 中补充交叉特征。
        private transient String generatedAt;

        @Override
        public void open(Configuration parameters) {
            generatedAt = Instant.now().toString();
        }

        @Override
        public Sample map(Sample sample) {
            // 交叉特征：小时 x 性别、性别 x 分类，用于增强 MMoE 对场景差异的表达。
            sample.hourGender = sample.pHour + "_" + safe(sample.gender);
            sample.genderCategory = safe(sample.gender) + "_" + sample.categoryId;
            sample.generatedAt = generatedAt;
            return sample;
        }
    }

    public static final class Interaction implements Serializable {
        // Hive/Sqoop 导入后的原始交互字段，对应 MMoE 数据集中的行为、用户和视频侧信息。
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

        public static Interaction parse(String line) {
            // Sqoop 导入 Hive 时使用 \001 作为字段分隔符，这里按固定字段顺序解析。
            String[] p = split(line);
            Interaction row = new Interaction();
            row.id = longAt(p, 0);
            row.userId = longAt(p, 1);
            row.pid = longAt(p, 2);
            row.authorId = longAt(p, 3);
            row.categoryId = longAt(p, 4);
            row.categoryLevel = intAt(p, 5);
            row.parentId = longAt(p, 6);
            row.rootId = longAt(p, 7);
            row.exposedTime = longAt(p, 8);
            row.authorFansCount = longAt(p, 9);
            row.watchTime = doubleAt(p, 10);
            row.duration = doubleAt(p, 11);
            row.cvmLike = intAt(p, 12);
            row.click = intAt(p, 13);
            row.comment = intAt(p, 14);
            row.follow = intAt(p, 15);
            row.collect = intAt(p, 16);
            row.forward = intAt(p, 17);
            row.hate = intAt(p, 18);
            row.tagName = textAt(p, 19);
            row.title = textAt(p, 20);
            row.pHour = intAt(p, 21);
            row.pDate = intAt(p, 22);
            row.gender = textAt(p, 23);
            row.age = intAt(p, 24);
            row.modPrice = doubleAt(p, 25);
            row.freCity = textAt(p, 26);
            row.freCommunityType = textAt(p, 27);
            row.freCityLevel = textAt(p, 28);
            return row;
        }
    }

    public static final class Category implements Serializable {
        // 分类维表字段，用于给样本补齐中文/英文分类名称以及父级分类信息。
        public int categoryLevel;
        public long categoryId;
        public String categoryNameCn;
        public long parentId;
        public long rootId;
        public String categoryNameEn;

        public static Category parse(String line) {
            String[] p = split(line);
            Category row = new Category();
            row.categoryLevel = intAt(p, 0);
            row.categoryId = longAt(p, 1);
            row.categoryNameCn = textAt(p, 2);
            row.parentId = longAt(p, 3);
            row.rootId = longAt(p, 4);
            row.categoryNameEn = textAt(p, 5);
            return row;
        }
    }

    public static final class Stat implements Serializable {
        public long key;
        public double ctr;
        public double likeRate;
    }

    public static final class Sample implements Serializable {
        // 最终训练样本字段，字段顺序由 toLine 控制，需要和 Python 侧 SAMPLE_FIELDS 一一对应。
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
            sample.authorSmoothedCtr = 0.5;
            sample.authorSmoothedLike = 0.5;
            sample.categorySmoothedCtr = 0.5;
            sample.categorySmoothedLike = 0.5;
            sample.userSmoothedCtr = 0.5;
            return sample;
        }

        public boolean testSplit() {
            // 简单稳定切分：id 能被 5 整除的样本进入测试集，其余进入训练集。
            return id % 5 == 0;
        }

        public String toLine() {
            // 训练样本最终仍写成 \001 分隔的文本，便于 Hive、HDFS 和 Python worker 共同读取。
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

    private static String[] split(String line) {
        return line == null ? new String[0] : line.split(SEP, -1);
    }

    private static long longAt(String[] p, int index) {
        try {
            return Long.parseLong(textAt(p, index));
        } catch (Exception ignored) {
            return 0L;
        }
    }

    private static int intAt(String[] p, int index) {
        try {
            return Integer.parseInt(textAt(p, index));
        } catch (Exception ignored) {
            return 0;
        }
    }

    private static double doubleAt(String[] p, int index) {
        try {
            return Double.parseDouble(textAt(p, index));
        } catch (Exception ignored) {
            return 0.0;
        }
    }

    private static String textAt(String[] p, int index) {
        if (index < 0 || index >= p.length || p[index] == null || "\\N".equals(p[index])) {
            return "";
        }
        return p[index].trim();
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

    private static String trimSlash(String value) {
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }

    private static String defaultMysqlUrl(ParameterTool params) {
        String host = params.get("mysql-host", "192.168.88.1");
        String port = params.get("mysql-port", "3306");
        String database = params.get("mysql-database", "flink-video");
        return "jdbc:mysql://" + host + ":" + port + "/" + database
                + "?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&characterEncoding=utf8";
    }

    private static String json(String value) {
        String safe = value == null ? "" : value.replace("\\", "\\\\").replace("\"", "\\\"");
        return "\"" + safe + "\"";
    }
}
