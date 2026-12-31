-- NULL excludes old, pending and non-pilot cancellations. Zero is a real
-- cutoff for a confirmed pilot cancellation with an empty queue.
ALTER TABLE seckill_order_resolutions
    ADD COLUMN restock_cutoff BIGINT UNSIGNED NULL;

-- Retain inactive rows. Under the voucher rule lock, the greatest queue_seq
-- is the high-water mark. Reactivation moves the row to a fresh position.
CREATE TABLE restock_subscriptions (
    voucher_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT UNSIGNED NOT NULL,
    queue_seq BIGINT UNSIGNED NOT NULL,
    last_sent_at DATETIME(3) NULL,
    PRIMARY KEY (voucher_id, user_id),
    UNIQUE KEY uq_restock_queue (voucher_id, queue_seq),
    FOREIGN KEY (voucher_id) REFERENCES voucher_redemption_rules (voucher_id),
    CHECK (user_id > 0 AND version > 0 AND queue_seq > 0)
) ENGINE=InnoDB;

CREATE TABLE restock_events (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    cutoff_seq BIGINT UNSIGNED NOT NULL,
    cursor_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    next_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    status ENUM('pending','done','sold_out','expired') NOT NULL DEFAULT 'pending',
    UNIQUE KEY uq_restock_order (order_id),
    KEY idx_restock_pending (status, next_attempt_at, id),
    FOREIGN KEY (order_id) REFERENCES seckill_order_resolutions (order_id),
    FOREIGN KEY (voucher_id) REFERENCES voucher_redemption_rules (voucher_id),
    CHECK (cursor_seq <= cutoff_seq)
) ENGINE=InnoDB;

CREATE TABLE restock_alerts (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    event_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    subscription_version BIGINT UNSIGNED NOT NULL,
    sent_at DATETIME(3) NOT NULL,
    clicked_at DATETIME(3) NULL,
    sold_out_at_click BOOLEAN NULL,
    UNIQUE KEY uq_restock_recipient (event_id, user_id),
    KEY idx_restock_inbox (user_id, id),
    FOREIGN KEY (event_id) REFERENCES restock_events (id),
    FOREIGN KEY (voucher_id, user_id) REFERENCES restock_subscriptions (voucher_id, user_id),
    CHECK ((clicked_at IS NULL) = (sold_out_at_click IS NULL))
) ENGINE=InnoDB;
