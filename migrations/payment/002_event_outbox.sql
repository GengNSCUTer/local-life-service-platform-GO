CREATE TABLE IF NOT EXISTS payment_event_outbox (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payload JSON NOT NULL,
    published_at DATETIME(3) NULL,
    KEY idx_payment_events_pending (published_at, id)
) ENGINE=InnoDB;
