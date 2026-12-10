ALTER TABLE user_profile_outbox
    ADD COLUMN lease_until DATETIME(3) NULL,
    ADD COLUMN lease_token CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
    ADD COLUMN attempts INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN next_attempt_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD COLUMN created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    ADD KEY idx_profile_outbox_due (published_at, next_attempt_at, id),
    ADD KEY idx_profile_outbox_order (user_id, published_at, profile_version),
    ADD KEY idx_profile_outbox_lease (lease_token);
