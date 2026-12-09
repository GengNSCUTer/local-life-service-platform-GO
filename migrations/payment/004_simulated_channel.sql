ALTER TABLE simulated_payments
    MODIFY COLUMN status ENUM('pending', 'captured', 'refunded', 'closed') NOT NULL DEFAULT 'pending',
    ADD COLUMN protocol_version TINYINT UNSIGNED NOT NULL DEFAULT 1;

ALTER TABLE payment_event_outbox
    ADD COLUMN protocol_version TINYINT UNSIGNED NOT NULL DEFAULT 1,
    ADD KEY idx_payment_events_version_pending (protocol_version, published_at, id);

CREATE TABLE simulated_channel_payments (
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    status ENUM('pending', 'captured', 'closed') NOT NULL DEFAULT 'pending',
    capture_reference VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NULL UNIQUE,
    query_blocked_until DATETIME(3) NULL,
    close_blocked_until DATETIME(3) NULL,
    FOREIGN KEY (payment_id) REFERENCES simulated_payments (payment_id)
) ENGINE=InnoDB;

CREATE TABLE payment_channel_checks (
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    next_check_at DATETIME(3) NOT NULL,
    close_requested BOOLEAN NOT NULL DEFAULT FALSE,
    KEY idx_payment_channel_checks_due (next_check_at, payment_id),
    FOREIGN KEY (payment_id) REFERENCES simulated_payments (payment_id)
) ENGINE=InnoDB;

INSERT INTO simulated_channel_payments (payment_id)
SELECT payment_id FROM simulated_payments WHERE status = 'pending';

INSERT INTO payment_channel_checks (payment_id, next_check_at)
SELECT payment_id, TIMESTAMPADD(SECOND, 30, UTC_TIMESTAMP(3)) FROM simulated_payments WHERE status = 'pending';
