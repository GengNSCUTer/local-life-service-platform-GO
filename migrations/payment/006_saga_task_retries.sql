ALTER TABLE payment_deferred_refunds
    ADD COLUMN next_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD COLUMN created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD COLUMN first_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD COLUMN attempts INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN last_error VARCHAR(512) NULL,
    ADD COLUMN manual_at DATETIME(3) NULL,
    ADD KEY idx_payment_refunds_due (manual_at, next_attempt_at, payment_id);

ALTER TABLE payment_channel_checks
    ADD COLUMN created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD COLUMN first_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD COLUMN attempts INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN last_error VARCHAR(512) NULL,
    ADD COLUMN manual_at DATETIME(3) NULL;
