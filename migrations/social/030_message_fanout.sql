-- Apply only to the separate Social database after 029. Keep completed jobs
-- and their cursors: an arbitrarily late Kafka replay must not fan out again.
SET @message_shard_ddl = IF(
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
            AND table_name = 'social_special_follows' AND column_name = 'message_shard'),
    'SELECT 1', 'ALTER TABLE social_special_follows ADD COLUMN message_shard TINYINT UNSIGNED GENERATED ALWAYS AS (MOD(user_id, 8)) VIRTUAL'
);
PREPARE message_shard_stmt FROM @message_shard_ddl;
EXECUTE message_shard_stmt;
DEALLOCATE PREPARE message_shard_stmt;

SET @message_followers_ddl = IF(
    EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema = DATABASE()
            AND table_name = 'social_special_follows' AND index_name = 'idx_message_followers'),
    'SELECT 1', 'CREATE INDEX idx_message_followers ON social_special_follows (follow_user_id, message_shard, user_id, since_blog_id)'
);
PREPARE message_followers_stmt FROM @message_followers_ddl;
EXECUTE message_followers_stmt;
DEALLOCATE PREPARE message_followers_stmt;

CREATE TABLE IF NOT EXISTS social_message_fanout_jobs (
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
    sender_id BIGINT UNSIGNED NOT NULL,
    target_id BIGINT UNSIGNED NOT NULL,
    end_receiver BIGINT UNSIGNED NOT NULL,
    shard_count TINYINT UNSIGNED NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    remaining_shards TINYINT UNSIGNED NOT NULL,
    completed_at DATETIME(6) NULL,
    KEY idx_message_pending (completed_at, created_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS social_message_fanout_shards (
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    shard TINYINT UNSIGNED NOT NULL,
    last_receiver BIGINT UNSIGNED NOT NULL DEFAULT 0,
    due_at DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6),
    attempts TINYINT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (event_id, shard),
    KEY idx_message_ready (due_at, event_id, shard),
    FOREIGN KEY (event_id) REFERENCES social_message_fanout_jobs (event_id)
) ENGINE=InnoDB;
