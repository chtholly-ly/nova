CREATE DATABASE IF NOT EXISTS `flink-video`
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_unicode_ci;

USE `flink-video`;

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

  user_active_degree VARCHAR(32) NULL,
  is_lowactive_period TINYINT NOT NULL DEFAULT 0,
  is_live_streamer TINYINT NOT NULL DEFAULT 0,
  is_video_author TINYINT NOT NULL DEFAULT 0,
  follow_user_num INT NOT NULL DEFAULT 0,
  follow_user_num_range VARCHAR(32) NULL,
  fans_user_num INT NOT NULL DEFAULT 0,
  fans_user_num_range VARCHAR(32) NULL,
  friend_user_num INT NOT NULL DEFAULT 0,
  friend_user_num_range VARCHAR(32) NULL,
  register_days INT NOT NULL DEFAULT 0,
  register_days_range VARCHAR(32) NULL,
  onehot_features JSON NULL,

  gender VARCHAR(16) NULL,
  mod_price DECIMAL(10,2) NULL,
  fre_city VARCHAR(80) NULL,
  fre_community_type VARCHAR(80) NULL,
  fre_city_level VARCHAR(40) NULL,

  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS videos (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  video_code VARCHAR(64) NOT NULL UNIQUE,
  author_user_code VARCHAR(64) NULL,
  title VARCHAR(255) NOT NULL,
  description TEXT NULL,
  category VARCHAR(80) NULL,
  tags JSON NULL,
  storage_provider VARCHAR(20) NOT NULL DEFAULT 'minio',
  video_object_name VARCHAR(255) NULL,
  cover_object_name VARCHAR(255) NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'PUBLISHED',
  views_count BIGINT NOT NULL DEFAULT 0,
  likes_count BIGINT NOT NULL DEFAULT 0,
  comments_count BIGINT NOT NULL DEFAULT 0,
  shares_count BIGINT NOT NULL DEFAULT 0,

  video_type VARCHAR(40) NULL,
  upload_dt DATE NULL,
  upload_type VARCHAR(40) NULL,
  visible_status VARCHAR(32) NULL,
  video_duration DECIMAL(12,2) NULL,
  server_width DECIMAL(10,2) NULL,
  server_height DECIMAL(10,2) NULL,
  music_id VARCHAR(64) NULL,
  music_type VARCHAR(32) NULL,
  tag VARCHAR(255) NULL,

  category_id VARCHAR(64) NULL,
  category_level INT NULL,
  parent_id VARCHAR(64) NULL,
  root_id VARCHAR(64) NULL,
  tag_name VARCHAR(255) NULL,

  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  INDEX idx_videos_author_created (author_user_code, created_at),
  INDEX idx_videos_category_status (category, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
