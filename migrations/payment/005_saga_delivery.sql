ALTER TABLE payment_event_outbox
    ADD COLUMN lease_until DATETIME(3) NULL,
    ADD COLUMN lease_token CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
    ADD COLUMN attempts INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN next_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD COLUMN created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD KEY idx_payment_outbox_lease (lease_token),
    ADD KEY idx_payment_outbox_order (order_id, published_at, id),
    ADD KEY idx_payment_outbox_due (protocol_version, published_at, next_attempt_at, id);

CREATE TABLE payment_event_inbox (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    topic VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payload JSON NOT NULL,
    fingerprint BINARY(32) NOT NULL,
    state ENUM('pending','applied','manual') NOT NULL DEFAULT 'pending',
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    next_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    first_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    last_error VARCHAR(512) NULL,
    KEY idx_payment_inbox_due (state, next_attempt_at, id),
    KEY idx_payment_inbox_order (order_id, id, state)
) ENGINE=InnoDB;

CREATE TABLE payment_message_failures (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    topic VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    reason ENUM('invalid_payload','conflicting_event') NOT NULL,
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    other_order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    message_key MEDIUMBLOB NOT NULL,
    message_payload MEDIUMBLOB NOT NULL,
    resolved_at DATETIME(3) NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    UNIQUE KEY uq_payment_failure_source (topic, kafka_partition, kafka_offset),
    KEY idx_payment_failure_order (order_id, resolved_at),
    KEY idx_payment_failure_other_order (other_order_id, resolved_at)
) ENGINE=InnoDB;

CREATE TABLE payment_retry_audit (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    task VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    task_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    operator VARCHAR(128) NOT NULL,
    reason VARCHAR(512) NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3))
) ENGINE=InnoDB;
