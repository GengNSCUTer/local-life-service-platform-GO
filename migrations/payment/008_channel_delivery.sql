ALTER TABLE payment_attempts
    ADD COLUMN channel_expires_at DATETIME(3) NULL,
    ADD COLUMN checkout_url VARCHAR(512) CHARACTER SET ascii COLLATE ascii_bin NULL;

ALTER TABLE refunds
    ADD COLUMN channel_reference VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NULL,
    ADD UNIQUE KEY uq_channel_refund_reference (channel_reference);

CREATE TABLE payment_channel_refunds (
    refund_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    next_check_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    first_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    manual_at DATETIME(3) NULL,
    last_error VARCHAR(512) NULL,
    KEY idx_channel_refunds_due (manual_at, next_check_at, refund_id),
    FOREIGN KEY (refund_id) REFERENCES refunds (refund_id)
) ENGINE=InnoDB;

CREATE TABLE payment_callback_inbox (
    channel VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    callback_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    digest BINARY(32) NOT NULL,
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    received_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    PRIMARY KEY (channel, callback_id)
) ENGINE=InnoDB;
