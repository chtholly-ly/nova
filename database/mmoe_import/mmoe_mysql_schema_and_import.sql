USE `flink-video`;

CREATE TABLE IF NOT EXISTS mmoe_categories (
  category_level INT,
  category_id BIGINT PRIMARY KEY,
  category_name_cn VARCHAR(255),
  parent_id BIGINT,
  root_id BIGINT,
  category_name_en VARCHAR(255)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mmoe_interactions (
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
  KEY idx_mmoe_user (user_id),
  KEY idx_mmoe_pid (pid),
  KEY idx_mmoe_category (category_id),
  KEY idx_mmoe_date_hour (p_date, p_hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

TRUNCATE TABLE mmoe_categories;
TRUNCATE TABLE mmoe_interactions;

LOAD DATA LOCAL INFILE 'C:/Users/kishi/Desktop/大数据实时计算与实践/nova/database/mmoe_import/mmoe_categories.csv'
INTO TABLE mmoe_categories
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 LINES
(category_level, category_id, category_name_cn, parent_id, root_id, category_name_en);

LOAD DATA LOCAL INFILE 'C:/Users/kishi/Desktop/大数据实时计算与实践/nova/database/mmoe_import/mmoe_interactions_train.csv'
INTO TABLE mmoe_interactions
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 LINES
(user_id, pid, author_id, category_id, category_level, parent_id, root_id,
 exposed_time, author_fans_count, watch_time, duration,
 @cvm_like, @click, @comment, @follow, @collect, @forward, @hate,
 tag_name, title, p_hour, p_date, gender, age, mod_price,
 fre_city, fre_community_type, fre_city_level)
SET
  cvm_like = IF(LOWER(@cvm_like) IN ('true','1','t','yes'), 1, 0),
  click = IF(LOWER(@click) IN ('true','1','t','yes'), 1, 0),
  comment = IF(LOWER(@comment) IN ('true','1','t','yes'), 1, 0),
  follow = IF(LOWER(@follow) IN ('true','1','t','yes'), 1, 0),
  collect = IF(LOWER(@collect) IN ('true','1','t','yes'), 1, 0),
  forward = IF(LOWER(@forward) IN ('true','1','t','yes'), 1, 0),
  hate = IF(LOWER(@hate) IN ('true','1','t','yes'), 1, 0);

SELECT COUNT(*) AS mmoe_categories_count FROM mmoe_categories;
SELECT COUNT(*) AS mmoe_interactions_count FROM mmoe_interactions;

-- 最后 1000 条不入库，保留给实时增量训练和预测模拟：
-- C:/Users/kishi/Desktop/大数据实时计算与实践/nova/database/mmoe_import/mmoe_interactions_holdout_1000.csv
