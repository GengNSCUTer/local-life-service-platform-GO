ALTER TABLE seckill_orders
    ADD COLUMN payment_due_at DATETIME(3) NULL,
    ADD COLUMN payment_close_requested_at DATETIME(3) NULL,
    ADD KEY idx_seckill_payment_due (payment_due_at, id);

ALTER TABLE trade_payments ADD COLUMN protocol_version TINYINT UNSIGNED NOT NULL DEFAULT 1;
ALTER TABLE payment_event_outbox
    ADD COLUMN protocol_version TINYINT UNSIGNED NOT NULL DEFAULT 1,
    ADD KEY idx_payment_events_version_pending (protocol_version, published_at, id);
