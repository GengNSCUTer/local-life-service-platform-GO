RENAME TABLE simulated_payments TO payment_attempts;

ALTER TABLE payment_attempts
    ADD COLUMN attempt_no INT UNSIGNED NOT NULL DEFAULT 1,
    ADD COLUMN merchant_order_no VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (payment_id) STORED,
    ADD COLUMN channel VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'simulated',
    ADD COLUMN currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'CNY',
    MODIFY COLUMN status ENUM('pending','failed','closed','captured','refunded') NOT NULL DEFAULT 'pending',
    ADD UNIQUE KEY uq_payment_attempt (order_id, attempt_no),
    ADD UNIQUE KEY uq_payment_merchant_order (merchant_order_no),
    DROP INDEX order_id;

ALTER TABLE simulated_channel_payments
    MODIFY COLUMN status ENUM('pending','failed','closed','captured') NOT NULL DEFAULT 'pending';

ALTER TABLE payment_ledger DROP PRIMARY KEY, ADD PRIMARY KEY (payment_id, kind, reference_id);

CREATE TABLE refunds (
    refund_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    merchant_refund_no VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (refund_id) STORED,
    idempotency_key VARBINARY(96) NOT NULL,
    purpose ENUM('partial','full') NOT NULL,
    amount BIGINT UNSIGNED NOT NULL,
    status ENUM('pending','unknown','succeeded','failed') NOT NULL DEFAULT 'pending',
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    UNIQUE KEY uq_refund_request (payment_id, purpose, idempotency_key),
    UNIQUE KEY uq_merchant_refund (merchant_refund_no),
    KEY idx_refund_balance (payment_id, status),
    FOREIGN KEY (payment_id) REFERENCES payment_attempts (payment_id)
) ENGINE=InnoDB;

INSERT INTO refunds (refund_id, payment_id, idempotency_key, purpose, amount, status)
SELECT reference_id, payment_id, reference_id, 'full', amount, 'succeeded' FROM payment_ledger WHERE kind='refund';
