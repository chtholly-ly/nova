package com.example.shortvideo.service;

import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
public class DatabaseSchemaService {

    private final JdbcTemplate jdbcTemplate;

    public DatabaseSchemaService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @PostConstruct
    public void ensureSchema() {
        ensureUsers();
        ensureFollow();
        ensureDirectMessages();
        ensureVideos();
        ensureVideoLikes();
        ensureVideoCollections();
        ensureVideoWatchHistory();
        ensureVideoWatchLater();
        ensureVideoComments();
        ensureVideoCommentLikes();
        ensureBehaviorLogs();
        ensureCategories();
        seedBaseData();
        normalizeBehaviorLogUserIds();
        normalizeBehaviorLogVideoIds();
        normalizeBehaviorLogAuthorUserIds();
        normalizeExistingModelCategories();
    }

    private void ensureUsers() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS users (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  user_code VARCHAR(64) NOT NULL UNIQUE,
                  account VARCHAR(80) NOT NULL UNIQUE,
                  password_hash VARCHAR(120) NOT NULL,
                  nickname VARCHAR(80) NOT NULL,
                  avatar_object_name VARCHAR(255) NULL,
                  bio VARCHAR(255) NULL,
                  douyin_id VARCHAR(64) NULL,
                  location VARCHAR(80) NULL,
                  age VARCHAR(32) NULL,
                  interest_tags VARCHAR(500) NULL,
                  followers_count BIGINT NOT NULL DEFAULT 0,
                  following_count BIGINT NOT NULL DEFAULT 0,
                  likes_count BIGINT NOT NULL DEFAULT 0,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
        addColumnIfMissing("users", "user_active_degree", "VARCHAR(32) NULL");
        addColumnIfMissing("users", "is_lowactive_period", "TINYINT NOT NULL DEFAULT 0");
        addColumnIfMissing("users", "is_live_streamer", "TINYINT NOT NULL DEFAULT 0");
        addColumnIfMissing("users", "is_video_author", "TINYINT NOT NULL DEFAULT 0");
        addColumnIfMissing("users", "follow_user_num", "INT NOT NULL DEFAULT 0");
        addColumnIfMissing("users", "follow_user_num_range", "VARCHAR(32) NULL");
        addColumnIfMissing("users", "fans_user_num", "INT NOT NULL DEFAULT 0");
        addColumnIfMissing("users", "fans_user_num_range", "VARCHAR(32) NULL");
        addColumnIfMissing("users", "friend_user_num", "INT NOT NULL DEFAULT 0");
        addColumnIfMissing("users", "friend_user_num_range", "VARCHAR(32) NULL");
        addColumnIfMissing("users", "register_days", "INT NOT NULL DEFAULT 0");
        addColumnIfMissing("users", "register_days_range", "VARCHAR(32) NULL");
        addColumnIfMissing("users", "interest_tags", "VARCHAR(500) NULL");
        addColumnIfMissing("users", "onehot_features", "JSON NULL");
        addColumnIfMissing("users", "gender", "VARCHAR(16) NULL");
        addColumnIfMissing("users", "mod_price", "DECIMAL(10,2) NULL");
        addColumnIfMissing("users", "fre_city", "VARCHAR(80) NULL");
        addColumnIfMissing("users", "fre_community_type", "VARCHAR(80) NULL");
        addColumnIfMissing("users", "fre_city_level", "VARCHAR(40) NULL");
    }

    private void ensureFollow() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS `follow` (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  follower_id BIGINT NOT NULL,
                  followed_id BIGINT NOT NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE KEY uk_follow_follower_followed (follower_id, followed_id),
                  INDEX idx_follow_follower_created (follower_id, created_at),
                  INDEX idx_follow_followed_created (followed_id, created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureDirectMessages() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS direct_messages (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  message_code VARCHAR(80) NOT NULL UNIQUE,
                  sender_id BIGINT NOT NULL,
                  recipient_id BIGINT NOT NULL,
                  content VARCHAR(1000) NOT NULL,
                  read_at DATETIME NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  INDEX idx_dm_sender_recipient_created (sender_id, recipient_id, created_at),
                  INDEX idx_dm_recipient_sender_created (recipient_id, sender_id, created_at),
                  INDEX idx_dm_user_created (sender_id, created_at),
                  INDEX idx_dm_inbox_created (recipient_id, created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureVideos() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS videos (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  video_code VARCHAR(64) NOT NULL UNIQUE,
                  author_user_code VARCHAR(64) NULL,
                  title VARCHAR(255) NOT NULL,
                  description TEXT NULL,
                  category VARCHAR(80) NULL,
                  tags JSON NULL,
                  video_object_name VARCHAR(255) NULL,
                  cover_object_name VARCHAR(255) NULL,
                  status VARCHAR(32) NOT NULL DEFAULT 'PUBLISHED',
                  views_count BIGINT NOT NULL DEFAULT 0,
                  likes_count BIGINT NOT NULL DEFAULT 0,
                  comments_count BIGINT NOT NULL DEFAULT 0,
                  shares_count BIGINT NOT NULL DEFAULT 0,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                  INDEX idx_videos_author_created (author_user_code, created_at),
                  INDEX idx_videos_category_status (category, status)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
        addColumnIfMissing("videos", "video_type", "VARCHAR(40) NULL");
        addColumnIfMissing("videos", "upload_dt", "DATE NULL");
        addColumnIfMissing("videos", "upload_type", "VARCHAR(40) NULL");
        addColumnIfMissing("videos", "visible_status", "VARCHAR(32) NULL");
        addColumnIfMissing("videos", "video_duration", "DECIMAL(12,2) NULL");
        addColumnIfMissing("videos", "server_width", "DECIMAL(10,2) NULL");
        addColumnIfMissing("videos", "server_height", "DECIMAL(10,2) NULL");
        addColumnIfMissing("videos", "music_id", "VARCHAR(64) NULL");
        addColumnIfMissing("videos", "music_type", "VARCHAR(32) NULL");
        addColumnIfMissing("videos", "tag", "VARCHAR(255) NULL");
        addColumnIfMissing("videos", "category_id", "VARCHAR(64) NULL");
        addColumnIfMissing("videos", "category_level", "INT NULL");
        addColumnIfMissing("videos", "parent_id", "VARCHAR(64) NULL");
        addColumnIfMissing("videos", "root_id", "VARCHAR(64) NULL");
        addColumnIfMissing("videos", "tag_name", "VARCHAR(255) NULL");
        addColumnIfMissing("videos", "storage_provider", "VARCHAR(20) NOT NULL DEFAULT 'minio'");
    }

    private void ensureBehaviorLogs() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS behavior_logs (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  event_id VARCHAR(80) NOT NULL UNIQUE,
                  user_id BIGINT NOT NULL,
                  video_id BIGINT NOT NULL,
                  author_user_id BIGINT NULL,
                  behavior_type VARCHAR(32) NOT NULL,
                  event_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  event_date CHAR(8) NULL,
                  event_hourmin CHAR(4) NULL,
                  event_time_ms BIGINT NULL,
                  p_date CHAR(8) NULL,
                  p_hour CHAR(2) NULL,
                  exposed_time BIGINT NULL,
                  is_click TINYINT NOT NULL DEFAULT 0,
                  is_like TINYINT NOT NULL DEFAULT 0,
                  is_follow TINYINT NOT NULL DEFAULT 0,
                  is_comment TINYINT NOT NULL DEFAULT 0,
                  is_forward TINYINT NOT NULL DEFAULT 0,
                  is_hate TINYINT NOT NULL DEFAULT 0,
                  long_view TINYINT NOT NULL DEFAULT 0,
                  play_time_ms BIGINT NOT NULL DEFAULT 0,
                  duration_ms BIGINT NOT NULL DEFAULT 0,
                  profile_stay_time BIGINT NOT NULL DEFAULT 0,
                  comment_stay_time BIGINT NOT NULL DEFAULT 0,
                  is_profile_enter TINYINT NOT NULL DEFAULT 0,
                  is_rand TINYINT NOT NULL DEFAULT 0,
                  tab VARCHAR(32) NULL,
                  watch_time DECIMAL(12,2) NULL,
                  duration DECIMAL(12,2) NULL,
                  cvm_like TINYINT NOT NULL DEFAULT 0,
                  click TINYINT NOT NULL DEFAULT 0,
                  comment TINYINT NOT NULL DEFAULT 0,
                  follow TINYINT NOT NULL DEFAULT 0,
                  collect TINYINT NOT NULL DEFAULT 0,
                  forward TINYINT NOT NULL DEFAULT 0,
                  hate TINYINT NOT NULL DEFAULT 0,
                  category_id VARCHAR(64) NULL,
                  category_level INT NULL,
                  parent_id VARCHAR(64) NULL,
                  root_id VARCHAR(64) NULL,
                  tag_name VARCHAR(255) NULL,
                  title VARCHAR(255) NULL,
                  author_fans_count BIGINT NULL,
                  request_id VARCHAR(64) NULL,
                  scene VARCHAR(64) NULL,
                  source VARCHAR(64) NULL,
                  properties JSON NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  INDEX idx_logs_user_id_time (user_id, event_time),
                  INDEX idx_logs_video_id_time (video_id, event_time),
                  INDEX idx_logs_date_hour (event_date, event_hourmin),
                  INDEX idx_logs_category (category_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
        addColumnIfMissing("behavior_logs", "user_id", "BIGINT NULL");
        addColumnIfMissing("behavior_logs", "video_id", "BIGINT NULL");
        addColumnIfMissing("behavior_logs", "author_user_id", "BIGINT NULL");
        addIndexIfMissing("behavior_logs", "idx_logs_user_id_time", "user_id, event_time");
        addIndexIfMissing("behavior_logs", "idx_logs_video_id_time", "video_id, event_time");
    }

    private void ensureVideoLikes() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS video_likes (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  user_id BIGINT NOT NULL,
                  video_id BIGINT NOT NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE KEY uk_video_likes_user_video (user_id, video_id),
                  INDEX idx_video_likes_user_created (user_id, created_at),
                  INDEX idx_video_likes_video_created (video_id, created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureVideoCollections() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS video_collections (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  user_id BIGINT NOT NULL,
                  video_id BIGINT NOT NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE KEY uk_video_collections_user_video (user_id, video_id),
                  INDEX idx_video_collections_user_created (user_id, created_at),
                  INDEX idx_video_collections_video_created (video_id, created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureVideoWatchHistory() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS video_watch_history (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  user_id BIGINT NOT NULL,
                  video_id BIGINT NOT NULL,
                  watch_count BIGINT NOT NULL DEFAULT 1,
                  watched_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                  UNIQUE KEY uk_video_watch_history_user_video (user_id, video_id),
                  INDEX idx_video_watch_history_user_watched (user_id, watched_at),
                  INDEX idx_video_watch_history_video_watched (video_id, watched_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureVideoWatchLater() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS video_watch_later (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  user_id BIGINT NOT NULL,
                  video_id BIGINT NOT NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE KEY uk_video_watch_later_user_video (user_id, video_id),
                  INDEX idx_video_watch_later_user_created (user_id, created_at),
                  INDEX idx_video_watch_later_video_created (video_id, created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureVideoComments() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS video_comments (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  comment_code VARCHAR(80) NOT NULL UNIQUE,
                  user_id BIGINT NOT NULL,
                  video_id BIGINT NOT NULL,
                  content TEXT NOT NULL,
                  likes_count BIGINT NOT NULL DEFAULT 0,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                  INDEX idx_video_comments_video_created (video_id, created_at),
                  INDEX idx_video_comments_user_created (user_id, created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureVideoCommentLikes() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS video_comment_likes (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  user_id BIGINT NOT NULL,
                  comment_id BIGINT NOT NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  UNIQUE KEY uk_video_comment_likes_user_comment (user_id, comment_id),
                  INDEX idx_video_comment_likes_user_created (user_id, created_at),
                  INDEX idx_video_comment_likes_comment_created (comment_id, created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void ensureCategories() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS categories (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  category_id VARCHAR(64) NOT NULL UNIQUE,
                  category_level INT NULL,
                  category_name_cn VARCHAR(120) NULL,
                  category_name_en VARCHAR(120) NULL,
                  parent_id VARCHAR(64) NULL,
                  root_id VARCHAR(64) NULL,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
    }

    private void seedBaseData() {
        jdbcTemplate.update("""
                INSERT INTO users (
                  user_code, account, password_hash, nickname, avatar_object_name,
                  bio, douyin_id, location, age, followers_count, following_count, likes_count,
                  user_active_degree, is_live_streamer, is_video_author, follow_user_num,
                  follow_user_num_range, fans_user_num, fans_user_num_range, friend_user_num,
                  friend_user_num_range, register_days, register_days_range, onehot_features,
                  gender, mod_price, fre_city, fre_community_type, fre_city_level
                ) VALUES (
                  'u10001', 'creator_demo', '123456', 'Data Stream Creator', 'avatars/u10001.jpg',
                  'Realtime recommendation demo account', '1166680377', 'Zunyi', '20',
                  12890, 256, 345678,
                  'full_active', 1, 1, 514,
                  '500+', 150, '[100,1k)', 34,
                  '[30,60)', 799, '730+', JSON_ARRAY(1,1,29,949,1.0,0,0,14,135,6,3,0,0.0,1.0,0.0,0.0,0.0,0.0),
                  'M', 2699, 'Zunyi', 'unknown', 'third-tier'
                )
                ON DUPLICATE KEY UPDATE
                  nickname = VALUES(nickname),
                  avatar_object_name = VALUES(avatar_object_name),
                  bio = VALUES(bio),
                  douyin_id = VALUES(douyin_id),
                  location = VALUES(location),
                  age = VALUES(age),
                  followers_count = VALUES(followers_count),
                  following_count = VALUES(following_count),
                  likes_count = VALUES(likes_count),
                  user_active_degree = VALUES(user_active_degree),
                  is_live_streamer = VALUES(is_live_streamer),
                  is_video_author = VALUES(is_video_author),
                  follow_user_num = VALUES(follow_user_num),
                  follow_user_num_range = VALUES(follow_user_num_range),
                  fans_user_num = VALUES(fans_user_num),
                  fans_user_num_range = VALUES(fans_user_num_range),
                  friend_user_num = VALUES(friend_user_num),
                  friend_user_num_range = VALUES(friend_user_num_range),
                  register_days = VALUES(register_days),
                  register_days_range = VALUES(register_days_range),
                  onehot_features = VALUES(onehot_features),
                  gender = VALUES(gender),
                  mod_price = VALUES(mod_price),
                  fre_city = VALUES(fre_city),
                  fre_community_type = VALUES(fre_community_type),
                  fre_city_level = VALUES(fre_city_level),
                  updated_at = CURRENT_TIMESTAMP
                """);
        seedCategory("36", 1, "Positive energy", "positive energy", "36", "36");
        seedCategory("577", 2, "Food sales", "gourmet food sales", "12", "12");
        seedVideo("v1001", "City night run 12km", "sports", "36", "Positive energy", 21103);
        seedVideo("v1002", "Realtime recommendation pipeline in three minutes", "tech", "577", "Knowledge", 91900);
        seedVideo("v1003", "Weekend livehouse clip", "music", "36", "Music", 47200);
        seedVideo("v1004", "Slow motion pour-over coffee", "life", "577", "Lifestyle", 36000);
        seedVideo("v1005", "Morning mist over West Lake", "travel", "36", "Travel", 51000);
    }

    private void seedCategory(String categoryId, int level, String cn, String en, String parentId, String rootId) {
        jdbcTemplate.update("""
                INSERT INTO categories (category_id, category_level, category_name_cn, category_name_en, parent_id, root_id)
                VALUES (?, ?, ?, ?, ?, ?)
                ON DUPLICATE KEY UPDATE
                  category_level = VALUES(category_level),
                  category_name_cn = VALUES(category_name_cn),
                  category_name_en = VALUES(category_name_en),
                  parent_id = VALUES(parent_id),
                  root_id = VALUES(root_id),
                  updated_at = CURRENT_TIMESTAMP
                """, categoryId, level, cn, en, parentId, rootId);
    }

    private void seedVideo(String videoCode, String title, String category, String categoryId, String tagName, int durationMs) {
        jdbcTemplate.update("""
                INSERT INTO videos (
                  video_code, author_user_code, title, description, category, tags,
                  video_object_name, cover_object_name, status, video_type, upload_dt, upload_type,
                  visible_status, video_duration, server_width, server_height, category_id,
                  category_level, parent_id, root_id, tag_name, tag
                ) VALUES (
                  ?, 'u10001', ?, ?, ?, JSON_ARRAY(?, 'short-video'),
                  ?, ?, 'PUBLISHED', 'NORMAL', CURRENT_DATE, 'LocalSeed',
                  '0', ?, 720, 1280, ?, 1, ?, ?, ?, ?
                )
                ON DUPLICATE KEY UPDATE
                  title = VALUES(title),
                  description = VALUES(description),
                  category = VALUES(category),
                  tags = VALUES(tags),
                  video_object_name = VALUES(video_object_name),
                  cover_object_name = VALUES(cover_object_name),
                  status = VALUES(status),
                  video_type = VALUES(video_type),
                  upload_dt = VALUES(upload_dt),
                  upload_type = VALUES(upload_type),
                  visible_status = VALUES(visible_status),
                  video_duration = VALUES(video_duration),
                  server_width = VALUES(server_width),
                  server_height = VALUES(server_height),
                  category_id = VALUES(category_id),
                  category_level = VALUES(category_level),
                  parent_id = VALUES(parent_id),
                  root_id = VALUES(root_id),
                  tag_name = VALUES(tag_name),
                  tag = VALUES(tag),
                  updated_at = CURRENT_TIMESTAMP
                """,
                videoCode,
                title,
                "Seeded demo video for recommendation model data.",
                category,
                category,
                "videos/" + videoCode + ".mp4",
                "covers/" + videoCode + ".jpg",
                durationMs,
                categoryId,
                categoryId,
                categoryId,
                tagName,
                tagName);
    }

    private void normalizeExistingModelCategories() {
        normalizeCategory("36", "Positive energy", "sports", "运动", "体育");
        normalizeCategory("36", "Travel", "travel", "旅行");
        normalizeCategory("36", "Music", "music", "音乐");
        normalizeCategory("577", "Knowledge", "tech", "科技", "知识");
        normalizeCategory("577", "Lifestyle", "life", "生活", "生活vlog");
        jdbcTemplate.update("""
                UPDATE behavior_logs logs
                JOIN videos video ON video.id = logs.video_id
                SET logs.category_id = video.category_id,
                    logs.category_level = video.category_level,
                    logs.parent_id = video.parent_id,
                    logs.root_id = video.root_id,
                    logs.tag_name = video.tag_name
                WHERE video.category_id IS NOT NULL
                """);
    }

    private void normalizeCategory(String categoryId, String tagName, String... aliases) {
        for (String alias : aliases) {
            jdbcTemplate.update("""
                    UPDATE videos
                    SET category_id = ?, parent_id = ?, root_id = ?, tag_name = ?, updated_at = CURRENT_TIMESTAMP
                    WHERE category_id = ? OR category = ?
                    """, categoryId, categoryId, categoryId, tagName, alias, alias);
            jdbcTemplate.update("""
                    UPDATE behavior_logs
                    SET category_id = ?, parent_id = ?, root_id = ?, tag_name = ?
                    WHERE category_id = ? OR tag_name = ?
            """, categoryId, categoryId, categoryId, tagName, alias, alias);
        }
    }

    private void normalizeBehaviorLogUserIds() {
        if (columnExists("behavior_logs", "user_code")) {
            jdbcTemplate.update("""
                    UPDATE behavior_logs logs
                    JOIN users user ON user.user_code = logs.user_code
                    SET logs.user_id = user.id
                    WHERE logs.user_id IS NULL OR logs.user_id <> user.id
                    """);
        }
        Long defaultUserId = jdbcTemplate.queryForObject(
                "SELECT id FROM users WHERE user_code = 'u10001' LIMIT 1",
                Long.class);
        if (defaultUserId != null) {
            jdbcTemplate.update("UPDATE behavior_logs SET user_id = ? WHERE user_id IS NULL", defaultUserId);
        }
        jdbcTemplate.execute("ALTER TABLE behavior_logs MODIFY COLUMN user_id BIGINT NOT NULL");
    }

    private void normalizeBehaviorLogVideoIds() {
        if (columnExists("behavior_logs", "video_code")) {
            jdbcTemplate.update("""
                    UPDATE behavior_logs logs
                    JOIN videos video ON video.video_code = logs.video_code
                    SET logs.video_id = video.id
                    WHERE logs.video_id IS NULL OR logs.video_id <> video.id
                    """);
        }
        Long defaultVideoId = jdbcTemplate.queryForObject(
                "SELECT id FROM videos ORDER BY id LIMIT 1",
                Long.class);
        if (defaultVideoId != null) {
            jdbcTemplate.update("UPDATE behavior_logs SET video_id = ? WHERE video_id IS NULL", defaultVideoId);
        }
        jdbcTemplate.execute("ALTER TABLE behavior_logs MODIFY COLUMN video_id BIGINT NOT NULL");
    }

    private void normalizeBehaviorLogAuthorUserIds() {
        jdbcTemplate.update("""
                UPDATE behavior_logs logs
                JOIN videos video ON video.id = logs.video_id
                JOIN users author ON author.user_code = video.author_user_code
                SET logs.author_user_id = author.id
                WHERE logs.author_user_id IS NULL OR logs.author_user_id <> author.id
                """);
        if (columnExists("behavior_logs", "author_user_code")) {
            jdbcTemplate.update("""
                    UPDATE behavior_logs logs
                    JOIN users author ON author.user_code = logs.author_user_code
                    SET logs.author_user_id = author.id
                    WHERE logs.author_user_id IS NULL OR logs.author_user_id <> author.id
                    """);
        }
        dropLegacyBehaviorCodeColumns();
    }

    private void dropLegacyBehaviorCodeColumns() {
        dropIndexIfExists("behavior_logs", "idx_logs_user_time");
        dropIndexIfExists("behavior_logs", "idx_logs_video_time");
        dropColumnIfExists("behavior_logs", "user_code");
        dropColumnIfExists("behavior_logs", "video_code");
        dropColumnIfExists("behavior_logs", "author_user_code");
    }

    private void addColumnIfMissing(String tableName, String columnName, String definition) {
        if (!columnExists(tableName, columnName)) {
            jdbcTemplate.execute("ALTER TABLE " + tableName + " ADD COLUMN " + columnName + " " + definition);
        }
    }

    private boolean columnExists(String tableName, String columnName) {
        Integer count = jdbcTemplate.queryForObject("""
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = ?
                  AND COLUMN_NAME = ?
                """, Integer.class, tableName, columnName);
        return count != null && count > 0;
    }

    private void addIndexIfMissing(String tableName, String indexName, String columns) {
        Integer count = jdbcTemplate.queryForObject("""
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.STATISTICS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = ?
                  AND INDEX_NAME = ?
                """, Integer.class, tableName, indexName);
        if (count == null || count == 0) {
            jdbcTemplate.execute("CREATE INDEX " + indexName + " ON " + tableName + " (" + columns + ")");
        }
    }

    private void dropIndexIfExists(String tableName, String indexName) {
        Integer count = jdbcTemplate.queryForObject("""
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.STATISTICS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = ?
                  AND INDEX_NAME = ?
                """, Integer.class, tableName, indexName);
        if (count != null && count > 0) {
            jdbcTemplate.execute("ALTER TABLE " + tableName + " DROP INDEX " + indexName);
        }
    }

    private void dropColumnIfExists(String tableName, String columnName) {
        if (columnExists(tableName, columnName)) {
            jdbcTemplate.execute("ALTER TABLE " + tableName + " DROP COLUMN " + columnName);
        }
    }
}
