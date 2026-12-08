SET @user_profile_version = IF(
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
            AND table_name = 'tb_user' AND column_name = 'profile_version'),
    'DO 0',
    'ALTER TABLE tb_user ADD COLUMN profile_version BIGINT UNSIGNED NOT NULL DEFAULT 1'
);
PREPARE user_profile_version_stmt FROM @user_profile_version;
EXECUTE user_profile_version_stmt;
DEALLOCATE PREPARE user_profile_version_stmt;

CREATE TABLE IF NOT EXISTS user_profile_outbox (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    profile_version BIGINT UNSIGNED NOT NULL,
    payload JSON NOT NULL,
    published_at DATETIME(3) NULL,
    UNIQUE KEY uq_user_profile_event_id (event_id),
    UNIQUE KEY uq_user_profile_version (user_id, profile_version),
    KEY idx_user_profile_pending (published_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
