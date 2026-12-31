-- Split Trade only, after 035. Provision policies and candidate sets through
-- trusted operations, never via an advisor, preview or confirmation request.
-- Keep policies for receipt retries. Disable with active=FALSE. Lock the
-- policy before editing candidates and bump rule_version on any revision.
CREATE TABLE growth_campaign_policies (
    experiment_id BIGINT UNSIGNED PRIMARY KEY,
    shop_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    rule_version BIGINT UNSIGNED NOT NULL,
    segment ENUM('new','recall','off_peak') NOT NULL,
    original_cents BIGINT UNSIGNED NOT NULL,
    discount_cents INT UNSIGNED NOT NULL DEFAULT 500,
    quota_count SMALLINT UNSIGNED NOT NULL DEFAULT 60,
    budget_cents INT UNSIGNED NOT NULL DEFAULT 30000,
    starts_at DATETIME(3) NOT NULL,
    claim_until DATETIME(3) NOT NULL,
    observe_until DATETIME(3) NOT NULL,
    historical_variance DOUBLE NOT NULL,
    minimum_difference DOUBLE NOT NULL,
    dashboard_date DATE NOT NULL,
    reference_experiment_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    valid_from DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    expires_at DATETIME(3) NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    KEY idx_campaign_shop (shop_id, active),
    FOREIGN KEY (voucher_id, shop_id) REFERENCES voucher_redemption_rules (voucher_id, shop_id),
    CHECK (experiment_id > 0 AND experiment_id <> reference_experiment_id AND rule_version > 0),
    CHECK (original_cents > 500 AND original_cents <= 9223372036854775807),
    CHECK (discount_cents = 500 AND quota_count = 60 AND budget_cents = 30000),
    CHECK (starts_at < claim_until AND claim_until <= observe_until),
    CHECK (historical_variance > 0 AND minimum_difference > 0),
    CHECK (active IN (0,1) AND valid_from < expires_at AND valid_from < starts_at)
) ENGINE=InnoDB;

CREATE TABLE growth_campaign_candidates (
    experiment_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (experiment_id, user_id),
    FOREIGN KEY (experiment_id) REFERENCES growth_campaign_policies (experiment_id),
    CHECK (user_id > 0)
) ENGINE=InnoDB;

-- The server derives the two response fields from an independent random
-- nonce and the approved content. No raw request ID, form, list or replay
-- credential is copied into the audit trail.
CREATE TABLE growth_campaign_approvals (
    actor_id BIGINT UNSIGNED NOT NULL,
    request_hash BINARY(32) NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    experiment_id BIGINT UNSIGNED NOT NULL,
    rule_version BIGINT UNSIGNED NOT NULL,
    owner_version BIGINT UNSIGNED NOT NULL,
    nonce BINARY(16) NOT NULL,
    form_hash BINARY(32) NOT NULL,
    content_hash BINARY(32) NOT NULL,
    created_at DATETIME(3) NOT NULL,
    expires_at DATETIME(3) NOT NULL,
    published_at DATETIME(3) NULL,
    PRIMARY KEY (actor_id, request_hash),
    UNIQUE KEY uq_campaign_nonce (nonce),
    FOREIGN KEY (experiment_id) REFERENCES growth_campaign_policies (experiment_id),
    CHECK (actor_id > 0 AND shop_id > 0 AND rule_version > 0 AND owner_version > 0),
    CHECK (created_at < expires_at),
    CHECK (published_at IS NULL OR (published_at >= created_at AND published_at < expires_at))
) ENGINE=InnoDB;

-- Reserve one attempt before the business transaction. Success is recorded
-- atomically with the write. Rejections survive rollback. Investigate pending
-- rows after an interrupted process or an unavailable DB.
CREATE TABLE growth_campaign_audit (
    attempt_id BINARY(16) PRIMARY KEY,
    actor_id BIGINT UNSIGNED NOT NULL,
    request_hash BINARY(32) NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    experiment_id BIGINT UNSIGNED NOT NULL,
    rule_version BIGINT UNSIGNED NOT NULL,
    owner_version BIGINT UNSIGNED NULL,
    action ENUM('preview','publish') NOT NULL,
    result ENUM('pending','previewed','published','replayed','invalid','denied','conflict','expired','failed') NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    finished_at DATETIME(3) NULL,
    KEY idx_campaign_audit_request (actor_id, request_hash, created_at),
    KEY idx_campaign_audit_shop (shop_id, experiment_id, created_at)
) ENGINE=InnoDB;
