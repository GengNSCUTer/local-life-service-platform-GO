CREATE TABLE social_profile_failures (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    topic VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    user_id BIGINT UNSIGNED NULL,
    reason VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    digest BINARY(32) NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    published_at DATETIME(3) NULL,
    next_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    lease_until DATETIME(3) NULL,
    lease_token CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    resolved_at DATETIME(3) NULL,
    UNIQUE KEY uq_profile_failure_source (topic,kafka_partition,kafka_offset),
    KEY idx_profile_failure_pending (published_at,next_attempt_at,id)
) ENGINE=InnoDB;

CREATE TABLE social_profile_reviews (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    failure_id BIGINT UNSIGNED NULL,
    user_id BIGINT UNSIGNED NULL,
    prior_version BIGINT UNSIGNED NULL,
    operator VARCHAR(96) NOT NULL,
    reason VARCHAR(512) NOT NULL,
    outcome VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
