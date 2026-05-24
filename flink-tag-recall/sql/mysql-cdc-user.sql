-- MySQL CDC user for Flink. Run with a MySQL admin account.
CREATE USER IF NOT EXISTS 'flink_cdc'@'%' IDENTIFIED BY 'flink_cdc_123';

GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
ON *.* TO 'flink_cdc'@'%';

FLUSH PRIVILEGES;

-- Required source column for user interest tags.
-- Skip this statement if the column already exists.
ALTER TABLE users ADD COLUMN interest_tags VARCHAR(500) NULL;
