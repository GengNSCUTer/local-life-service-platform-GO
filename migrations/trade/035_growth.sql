-- Split Trade only, after 034. Times in this migration are UTC milliseconds.
-- Historical orders have neither snapshot. New pilot confirmations set both.
ALTER TABLE seckill_orders
    ADD COLUMN original_cents BIGINT UNSIGNED NULL,
    ADD COLUMN payable_cents BIGINT UNSIGNED NULL,
    ADD CONSTRAINT chk_order_prices CHECK (
        (original_cents IS NULL AND payable_cents IS NULL) OR
        (original_cents IS NOT NULL AND payable_cents IS NOT NULL AND payable_cents > 0
         AND (original_cents = payable_cents OR original_cents = payable_cents + 500)));

-- Publish and enroll in one transaction under the merchant_shops row lock.
-- Only the two reservation counters may advance after publication.
CREATE TABLE growth_experiments (
    id BIGINT UNSIGNED PRIMARY KEY,
    shop_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    rule_version BIGINT UNSIGNED NOT NULL,
    actor_id BIGINT UNSIGNED NOT NULL,
    owner_version BIGINT UNSIGNED NOT NULL,
    request_hash BINARY(32) NOT NULL,
    content_hash BINARY(32) NOT NULL,
    published_at DATETIME(3) NOT NULL,
    starts_at DATETIME(3) NOT NULL,
    claim_until DATETIME(3) NOT NULL,
    observe_until DATETIME(3) NOT NULL,
    reserved_count SMALLINT UNSIGNED NOT NULL DEFAULT 0,
    reserved_cents INT UNSIGNED NOT NULL DEFAULT 0,
    UNIQUE KEY uq_experiment_request (actor_id, request_hash),
    UNIQUE KEY uq_experiment_version (id, rule_version),
    KEY idx_experiment_window (shop_id, starts_at, observe_until),
    FOREIGN KEY (voucher_id, shop_id) REFERENCES voucher_redemption_rules (voucher_id, shop_id),
    CHECK (id > 0 AND rule_version > 0 AND actor_id > 0 AND owner_version > 0),
    CHECK (published_at <= starts_at AND starts_at < claim_until AND claim_until <= observe_until),
    CHECK (reserved_count <= 60 AND reserved_cents <= 30000 AND reserved_cents = reserved_count * 500)
) ENGINE=InnoDB;

CREATE TABLE growth_rules (
    experiment_id BIGINT UNSIGNED NOT NULL,
    rule_version BIGINT UNSIGNED NOT NULL,
    segment ENUM('new','recall','off_peak') NOT NULL,
    time_zone VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'Asia/Shanghai',
    treatment_pct TINYINT UNSIGNED NOT NULL DEFAULT 50,
    historical_variance DOUBLE NOT NULL,
    minimum_difference DOUBLE NOT NULL,
    min_per_arm BIGINT UNSIGNED NOT NULL,
    original_cents BIGINT UNSIGNED NOT NULL,
    discount_cents INT UNSIGNED NOT NULL DEFAULT 500,
    quota_count SMALLINT UNSIGNED NOT NULL DEFAULT 60,
    budget_cents INT UNSIGNED NOT NULL DEFAULT 30000,
    PRIMARY KEY (experiment_id, rule_version),
    FOREIGN KEY (experiment_id, rule_version) REFERENCES growth_experiments (id, rule_version),
    CHECK (time_zone = 'Asia/Shanghai' AND treatment_pct = 50),
    CHECK (historical_variance > 0 AND minimum_difference > 0 AND min_per_arm > 0),
    CHECK (original_cents > 500 AND original_cents <= 9223372036854775807),
    CHECK (discount_cents = 500 AND quota_count = 60 AND budget_cents = 30000)
) ENGINE=InnoDB;

-- A NULL last_redeemed_at means no net redemption at the publication cutoff.
CREATE TABLE growth_assignments (
    experiment_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    rule_version BIGINT UNSIGNED NOT NULL,
    arm ENUM('control','treatment') NOT NULL,
    last_redeemed_at DATETIME(3) NULL,
    PRIMARY KEY (experiment_id, user_id),
    UNIQUE KEY uq_assignment_version (experiment_id, user_id, rule_version),
    FOREIGN KEY (experiment_id, rule_version) REFERENCES growth_rules (experiment_id, rule_version),
    CHECK (user_id > 0)
) ENGINE=InnoDB;

-- One permanent debit per person. A cancellation never releases an offer.
CREATE TABLE growth_offers (
    offer_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    experiment_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    rule_version BIGINT UNSIGNED NOT NULL,
    discount_cents INT UNSIGNED NOT NULL,
    claimed_at DATETIME(3) NOT NULL,
    UNIQUE KEY uq_offer_person (experiment_id, user_id),
    FOREIGN KEY (experiment_id, user_id, rule_version)
        REFERENCES growth_assignments (experiment_id, user_id, rule_version),
    CHECK (discount_cents = 500 AND CHAR_LENGTH(offer_id) = 26)
) ENGINE=InnoDB;

CREATE TABLE growth_order_bindings (
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    offer_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    bound_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    FOREIGN KEY (order_id) REFERENCES seckill_orders (id),
    FOREIGN KEY (offer_id) REFERENCES growth_offers (offer_id)
) ENGINE=InnoDB;

-- Only the independent inventory audit may seal a complete observation
-- window. Record historical blocking even when stock was later replenished.
-- The report checks the exact experiment, version, shop, voucher and window.
CREATE TABLE growth_inventory_coverage (
    experiment_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    rule_version BIGINT UNSIGNED NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    covered_from DATETIME(3) NOT NULL,
    covered_until DATETIME(3) NOT NULL,
    affected BOOLEAN NOT NULL,
    evidence_hash BINARY(32) NOT NULL,
    sealed_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    FOREIGN KEY (experiment_id, rule_version) REFERENCES growth_rules (experiment_id, rule_version),
    FOREIGN KEY (voucher_id, shop_id) REFERENCES voucher_redemption_rules (voucher_id, shop_id),
    CHECK (covered_from < covered_until AND covered_until <= sealed_at),
    CHECK (affected IN (0,1) AND evidence_hash <> 0x0000000000000000000000000000000000000000000000000000000000000000)
) ENGINE=InnoDB;
