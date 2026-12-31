-- Split Trade only, after 033. Keep receipts and reviews immutable.
CREATE TABLE voucher_reviews (
    entitlement_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    shop_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    request_hash BINARY(32) NOT NULL,
    stars TINYINT UNSIGNED NOT NULL,
    comment VARCHAR(200) CHARACTER SET utf8mb4 NOT NULL,
    created_at DATETIME(3) NOT NULL,
    UNIQUE KEY uq_review_request (user_id, request_hash),
    KEY idx_review_shop (shop_id, stars),
    FOREIGN KEY (entitlement_id, shop_id) REFERENCES voucher_entitlements (id, shop_id),
    CHECK (user_id > 0 AND stars BETWEEN 1 AND 5)
) ENGINE=InnoDB;

-- Explicitly provision trusted operators. A merchant grant gives no such access.
CREATE TABLE growth_operators (
    shop_id BIGINT UNSIGNED NOT NULL,
    actor_id BIGINT UNSIGNED NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    PRIMARY KEY (shop_id, actor_id),
    FOREIGN KEY (shop_id) REFERENCES merchant_shops (shop_id),
    CHECK (actor_id > 0 AND version > 0)
) ENGINE=InnoDB;

-- Append-only audit. A business reversal neither refunds nor changes a journal.
CREATE TABLE redemption_after_sales (
    entitlement_id BIGINT UNSIGNED NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    kind ENUM('after_sale','reversed') NOT NULL,
    version BIGINT UNSIGNED NOT NULL,
    actor_id BIGINT UNSIGNED NOT NULL,
    operator_version BIGINT UNSIGNED NOT NULL,
    request_hash BINARY(32) NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    PRIMARY KEY (entitlement_id, kind),
    UNIQUE KEY uq_after_sale_version (entitlement_id, version),
    UNIQUE KEY uq_after_sale_request (actor_id, request_hash),
    FOREIGN KEY (entitlement_id, shop_id) REFERENCES voucher_entitlements (id, shop_id),
    FOREIGN KEY (shop_id, actor_id) REFERENCES growth_operators (shop_id, actor_id),
    CHECK (version > 0 AND operator_version > 0)
) ENGINE=InnoDB;

-- Confirmations commit with their orders. Other trading stages already have
-- authoritative receipt or payment inbox data and are replayed on every read.
CREATE TABLE growth_events (
    source VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    event_hash BINARY(32) NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    occurred_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    UNIQUE KEY uq_growth_claim (order_id),
    FOREIGN KEY (order_id) REFERENCES seckill_orders (id),
    PRIMARY KEY (source, event_hash),
    KEY idx_growth_day (shop_id, source, occurred_at, user_id),
    FOREIGN KEY (voucher_id, shop_id) REFERENCES voucher_redemption_rules (voucher_id, shop_id),
    CHECK (user_id > 0 AND ((source='exposure' AND order_id IS NULL) OR
        (source='claimed' AND order_id IS NOT NULL)))
) ENGINE=InnoDB;

-- Only an independently audited count may seal exposure coverage. An absent
-- seal or different observed count leaves the metric unknown, even at zero.
CREATE TABLE growth_exposure_coverage (
    shop_id BIGINT UNSIGNED NOT NULL,
    business_date DATE NOT NULL,
    expected_count BIGINT UNSIGNED NOT NULL,
    sealed_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    PRIMARY KEY (shop_id, business_date),
    FOREIGN KEY (shop_id) REFERENCES merchant_shops (shop_id)
) ENGINE=InnoDB;
