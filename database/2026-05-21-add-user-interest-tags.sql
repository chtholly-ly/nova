USE `flink-video`;

ALTER TABLE users
  ADD COLUMN interest_tags VARCHAR(500) NULL;

-- Example:
-- UPDATE users
-- SET interest_tags = '游戏|音乐|生活vlog'
-- WHERE user_code = 'u10001';
