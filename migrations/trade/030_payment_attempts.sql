RENAME TABLE trade_payments TO trade_payment_attempts;

ALTER TABLE trade_payment_attempts
    ADD COLUMN attempt_no INT UNSIGNED NOT NULL DEFAULT 1,
    ADD COLUMN merchant_order_no VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (payment_id) STORED,
    ADD COLUMN channel VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'simulated',
    ADD COLUMN currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'CNY',
    ADD COLUMN status ENUM('pending','failed','closed','captured','refunding','refunded') NOT NULL DEFAULT 'pending',
    ADD UNIQUE KEY uq_trade_payment_attempt (order_id, attempt_no),
    ADD UNIQUE KEY uq_trade_merchant_order (merchant_order_no);

ALTER TABLE trade_payment_attempts DROP PRIMARY KEY, ADD PRIMARY KEY (payment_id);

ALTER TABLE seckill_orders ADD COLUMN current_payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL;

UPDATE seckill_orders o JOIN trade_payment_attempts p ON p.order_id = o.id
SET o.current_payment_id = p.payment_id, p.status = CASE o.payment_status
    WHEN 'paid' THEN 'captured' WHEN 'refunding' THEN 'refunding' WHEN 'refunded' THEN 'refunded'
    WHEN 'closed' THEN 'closed' ELSE 'pending' END;

CREATE TABLE trade_payment_start_requests (
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    idempotency_key VARBINARY(96) NOT NULL,
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (order_id, idempotency_key),
    FOREIGN KEY (payment_id) REFERENCES trade_payment_attempts (payment_id)
) ENGINE=InnoDB;
