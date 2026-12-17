CREATE TABLE IF NOT EXISTS social_message_outbox (
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
    sender_id BIGINT UNSIGNED NOT NULL,
    receiver_id BIGINT UNSIGNED NOT NULL,
    target_id BIGINT UNSIGNED NOT NULL,
    type VARCHAR(32) NOT NULL,
    due_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    lease_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    KEY idx_message_due (due_at, event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS social_special_follows (
    user_id BIGINT UNSIGNED NOT NULL,
    follow_user_id BIGINT UNSIGNED NOT NULL,
    since_blog_id BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (user_id, follow_user_id),
    KEY idx_special_followers (follow_user_id, user_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS social_notifications (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    receiver_id BIGINT UNSIGNED NOT NULL,
    sender_id BIGINT UNSIGNED NOT NULL,
    type VARCHAR(32) NOT NULL,
    target_id BIGINT UNSIGNED NOT NULL,
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    is_read TINYINT(1) NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_receiver_event (receiver_id, event_id),
    KEY idx_receiver_time (receiver_id, created_at, id),
    KEY idx_receiver_unread (receiver_id, is_read)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS social_feed_seen (
    user_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    last_seen_id BIGINT UNSIGNED NOT NULL
) ENGINE=InnoDB;
