package com.example.shortvideo.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class MmoeSimulationSampleService {

    private static final Logger log = LoggerFactory.getLogger(MmoeSimulationSampleService.class);
    private static final String TABLE_NAME = "mmoe_interactions_1000";

    private final JdbcTemplate jdbcTemplate;
    private final String holdoutPath;
    private final Object initLock = new Object();
    private final AtomicLong nextOffset = new AtomicLong();

    private volatile boolean initialized;
    private List<MmoeInteractionSample> samples = List.of();

    public MmoeSimulationSampleService(
            JdbcTemplate jdbcTemplate,
            @Value("${app.mmoe.simulation.holdout-path:database/mmoe_import/mmoe_interactions_holdout_1000.csv}") String holdoutPath) {
        this.jdbcTemplate = jdbcTemplate;
        this.holdoutPath = holdoutPath;
    }

    public void appendOneSample() {
        try {
            ensureInitialized();
            if (samples.isEmpty()) {
                return;
            }
            long offset = nextOffset.getAndIncrement();
            MmoeInteractionSample sample = samples.get(Math.floorMod(offset, samples.size()));
            insertSample(sample);
        } catch (Exception exception) {
            log.warn("Failed to append simulated MMoE interaction sample", exception);
        }
    }

    private void ensureInitialized() throws IOException {
        if (initialized) {
            return;
        }
        synchronized (initLock) {
            if (initialized) {
                return;
            }
            createTableIfMissing();
            samples = loadHoldoutSamples(resolveHoldoutPath());
            Long existingRows = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM " + TABLE_NAME, Long.class);
            nextOffset.set(existingRows == null ? 0 : existingRows);
            initialized = true;
            log.info("Loaded {} MMoE holdout samples; next simulated sample offset is {}", samples.size(), nextOffset.get());
        }
    }

    private void createTableIfMissing() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS mmoe_interactions_1000 (
                  id BIGINT AUTO_INCREMENT PRIMARY KEY,
                  user_id BIGINT,
                  pid BIGINT,
                  author_id BIGINT,
                  category_id BIGINT,
                  category_level INT,
                  parent_id BIGINT,
                  root_id BIGINT,
                  exposed_time BIGINT,
                  author_fans_count BIGINT,
                  watch_time DOUBLE,
                  duration DOUBLE,
                  cvm_like TINYINT,
                  click TINYINT,
                  comment TINYINT,
                  follow TINYINT,
                  collect TINYINT,
                  forward TINYINT,
                  hate TINYINT,
                  tag_name TEXT,
                  title TEXT,
                  p_hour INT,
                  p_date INT,
                  gender VARCHAR(16),
                  age INT,
                  mod_price DOUBLE,
                  fre_city VARCHAR(128),
                  fre_community_type VARCHAR(128),
                  fre_city_level VARCHAR(128),
                  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                  KEY idx_mmoe_1000_user (user_id),
                  KEY idx_mmoe_1000_pid (pid),
                  KEY idx_mmoe_1000_category (category_id),
                  KEY idx_mmoe_1000_date_hour (p_date, p_hour)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                """);
    }

    private Path resolveHoldoutPath() {
        Path configured = Path.of(holdoutPath);
        if (configured.isAbsolute() && Files.exists(configured)) {
            return configured;
        }
        Path workingDirectory = Path.of("").toAbsolutePath();
        Path fromWorkingDirectory = workingDirectory.resolve(configured).normalize();
        if (Files.exists(fromWorkingDirectory)) {
            return fromWorkingDirectory;
        }
        Path fromParentDirectory = workingDirectory.resolve("..").resolve(configured).normalize();
        if (Files.exists(fromParentDirectory)) {
            return fromParentDirectory;
        }
        return fromWorkingDirectory;
    }

    private List<MmoeInteractionSample> loadHoldoutSamples(Path path) throws IOException {
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        List<MmoeInteractionSample> loadedSamples = new ArrayList<>();
        for (int index = 1; index < lines.size(); index++) {
            String line = lines.get(index);
            if (line == null || line.isBlank()) {
                continue;
            }
            List<String> values = parseCsvLine(line);
            if (values.size() < 28) {
                log.warn("Skip malformed MMoE holdout row {}: expected 28 columns but got {}", index + 1, values.size());
                continue;
            }
            loadedSamples.add(MmoeInteractionSample.from(values));
        }
        return loadedSamples;
    }

    private List<String> parseCsvLine(String line) {
        List<String> values = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean quoted = false;
        for (int index = 0; index < line.length(); index++) {
            char ch = line.charAt(index);
            if (ch == '"') {
                if (quoted && index + 1 < line.length() && line.charAt(index + 1) == '"') {
                    current.append('"');
                    index++;
                } else {
                    quoted = !quoted;
                }
            } else if (ch == ',' && !quoted) {
                values.add(current.toString());
                current.setLength(0);
            } else {
                current.append(ch);
            }
        }
        values.add(current.toString());
        return values;
    }

    private void insertSample(MmoeInteractionSample sample) {
        jdbcTemplate.update("""
                INSERT INTO mmoe_interactions_1000 (
                  user_id, pid, author_id, category_id, category_level, parent_id, root_id,
                  exposed_time, author_fans_count, watch_time, duration,
                  cvm_like, click, comment, follow, collect, forward, hate,
                  tag_name, title, p_hour, p_date, gender, age, mod_price,
                  fre_city, fre_community_type, fre_city_level
                ) VALUES (
                  ?, ?, ?, ?, ?, ?, ?,
                  ?, ?, ?, ?,
                  ?, ?, ?, ?, ?, ?, ?,
                  ?, ?, ?, ?, ?, ?, ?,
                  ?, ?, ?
                )
                """,
                sample.userId(),
                sample.pid(),
                sample.authorId(),
                sample.categoryId(),
                sample.categoryLevel(),
                sample.parentId(),
                sample.rootId(),
                sample.exposedTime(),
                sample.authorFansCount(),
                sample.watchTime(),
                sample.duration(),
                sample.cvmLike(),
                sample.click(),
                sample.comment(),
                sample.follow(),
                sample.collect(),
                sample.forward(),
                sample.hate(),
                sample.tagName(),
                sample.title(),
                sample.pHour(),
                sample.pDate(),
                sample.gender(),
                sample.age(),
                sample.modPrice(),
                sample.freCity(),
                sample.freCommunityType(),
                sample.freCityLevel());
    }

    private record MmoeInteractionSample(
            Long userId,
            Long pid,
            Long authorId,
            Long categoryId,
            Integer categoryLevel,
            Long parentId,
            Long rootId,
            Long exposedTime,
            Long authorFansCount,
            BigDecimal watchTime,
            BigDecimal duration,
            Integer cvmLike,
            Integer click,
            Integer comment,
            Integer follow,
            Integer collect,
            Integer forward,
            Integer hate,
            String tagName,
            String title,
            Integer pHour,
            Integer pDate,
            String gender,
            Integer age,
            BigDecimal modPrice,
            String freCity,
            String freCommunityType,
            String freCityLevel) {

        static MmoeInteractionSample from(List<String> values) {
            return new MmoeInteractionSample(
                    longValue(values.get(0)),
                    longValue(values.get(1)),
                    longValue(values.get(2)),
                    longValue(values.get(3)),
                    intValue(values.get(4)),
                    longValue(values.get(5)),
                    longValue(values.get(6)),
                    longValue(values.get(7)),
                    longValue(values.get(8)),
                    decimalValue(values.get(9)),
                    decimalValue(values.get(10)),
                    booleanFlag(values.get(11)),
                    booleanFlag(values.get(12)),
                    booleanFlag(values.get(13)),
                    booleanFlag(values.get(14)),
                    booleanFlag(values.get(15)),
                    booleanFlag(values.get(16)),
                    booleanFlag(values.get(17)),
                    values.get(18),
                    values.get(19),
                    intValue(values.get(20)),
                    intValue(values.get(21)),
                    values.get(22),
                    intValue(values.get(23)),
                    decimalValue(values.get(24)),
                    values.get(25),
                    values.get(26),
                    values.get(27));
        }

        private static Long longValue(String value) {
            return value == null || value.isBlank() ? null : Long.valueOf(value.trim());
        }

        private static Integer intValue(String value) {
            return value == null || value.isBlank() ? null : Integer.valueOf(value.trim());
        }

        private static BigDecimal decimalValue(String value) {
            return value == null || value.isBlank() ? null : new BigDecimal(value.trim());
        }

        private static Integer booleanFlag(String value) {
            if (value == null) {
                return 0;
            }
            return switch (value.trim().toLowerCase()) {
                case "true", "1", "t", "yes" -> 1;
                default -> 0;
            };
        }
    }
}
