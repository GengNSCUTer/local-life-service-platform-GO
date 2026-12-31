-- Owner bindings are provisioned in Trade. Retain inactive rows and increment
-- version on every revoke or re-grant, including changes to the owner.
CREATE TABLE merchant_shops (
    shop_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    owner_id BIGINT UNSIGNED NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    updated_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    KEY idx_merchant_owner (owner_id, active),
    CHECK (shop_id > 0 AND owner_id > 0 AND version > 0)
) ENGINE=InnoDB;

CREATE TABLE merchant_staff (
    shop_id BIGINT UNSIGNED NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    updated_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    PRIMARY KEY (shop_id, user_id),
    FOREIGN KEY (shop_id) REFERENCES merchant_shops (shop_id),
    CHECK (user_id > 0 AND version > 0)
) ENGINE=InnoDB;

CREATE TABLE merchant_authorization_audit (
    actor_id BIGINT UNSIGNED NOT NULL,
    request_id VARBINARY(128) NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    target_user_id BIGINT UNSIGNED NOT NULL,
    action ENUM('bind_owner','revoke_owner','grant_staff','revoke_staff') NOT NULL,
    version BIGINT UNSIGNED NOT NULL,
    result VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    PRIMARY KEY (actor_id, request_id),
    KEY idx_authorization_history (shop_id, target_user_id, created_at)
) ENGINE=InnoDB;

-- Insert once with a new voucher. Never infer eligibility from existing sales.
CREATE TABLE voucher_redemption_rules (
    voucher_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    shop_id BIGINT UNSIGNED NOT NULL,
    valid_from DATETIME(3) NOT NULL,
    valid_until DATETIME(3) NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    UNIQUE KEY uq_redemption_voucher_shop (voucher_id, shop_id),
    KEY idx_redemption_shop_window (shop_id, valid_until, valid_from),
    FOREIGN KEY (voucher_id) REFERENCES voucher_seckill_links (voucher_id),
    FOREIGN KEY (shop_id) REFERENCES merchant_shops (shop_id),
    CHECK (valid_from < valid_until)
) ENGINE=InnoDB;

-- Expiry is derived from valid_until. An expired, unused entitlement can
-- still be voided by cancellation, without modifying the original use window.
CREATE TABLE voucher_entitlements (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    valid_from DATETIME(3) NOT NULL,
    valid_until DATETIME(3) NOT NULL,
    status ENUM('available','redeemed','void') NOT NULL DEFAULT 'available',
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    issued_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    redeemed_at DATETIME(3) NULL,
    voided_at DATETIME(3) NULL,
    UNIQUE KEY uq_entitlement_order (order_id),
    UNIQUE KEY uq_entitlement_payment (payment_id),
    UNIQUE KEY uq_entitlement_shop (id, shop_id),
    KEY idx_entitlement_shop_issued (shop_id, issued_at),
    KEY idx_entitlement_buyer (user_id, status, valid_until),
    KEY idx_entitlement_voucher_user (voucher_id, user_id),
    FOREIGN KEY (order_id) REFERENCES seckill_orders (id),
    FOREIGN KEY (payment_id) REFERENCES trade_payment_attempts (payment_id),
    FOREIGN KEY (voucher_id, shop_id) REFERENCES voucher_redemption_rules (voucher_id, shop_id),
    CHECK (valid_from < valid_until),
    CHECK ((status = 'available' AND redeemed_at IS NULL AND voided_at IS NULL)
        OR (status = 'redeemed' AND redeemed_at IS NOT NULL AND voided_at IS NULL)
        OR (status = 'void' AND redeemed_at IS NULL AND voided_at IS NOT NULL))
) ENGINE=InnoDB;

-- Keep the digest-to-entitlement mapping after expiry for receipt retries.
-- A fresh redemption still requires a live code and current shop authority.
CREATE TABLE redemption_codes (
    code_hash BINARY(32) NOT NULL PRIMARY KEY,
    entitlement_id BIGINT UNSIGNED NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    expires_at DATETIME(3) NOT NULL,
    FOREIGN KEY (entitlement_id, shop_id) REFERENCES voucher_entitlements (id, shop_id),
    CHECK (created_at < expires_at)
) ENGINE=InnoDB;

-- Only successful redemptions produce a receipt. Lookup by actor and request
-- must recheck live authorization for this shop, even after code expiry.
CREATE TABLE redemption_receipts (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    entitlement_id BIGINT UNSIGNED NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    actor_id BIGINT UNSIGNED NOT NULL,
    request_id VARBINARY(128) NOT NULL,
    authorization_role ENUM('owner','staff') NOT NULL,
    authorization_version BIGINT UNSIGNED NOT NULL,
    redeemed_at DATETIME(3) NOT NULL,
    UNIQUE KEY uq_receipt_entitlement (entitlement_id),
    UNIQUE KEY uq_receipt_request (actor_id, request_id),
    KEY idx_receipt_shop_day (shop_id, redeemed_at),
    FOREIGN KEY (entitlement_id, shop_id) REFERENCES voucher_entitlements (id, shop_id)
) ENGINE=InnoDB;
