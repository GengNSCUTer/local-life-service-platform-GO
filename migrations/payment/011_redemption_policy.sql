-- Existing attempts retain the legacy policy. Both Request and an early Close
-- must supply the same policy when creating a new pilot attempt.
ALTER TABLE payment_attempts
    ADD COLUMN redemption_policy VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    ADD CONSTRAINT chk_payment_redemption_policy CHECK (redemption_policy IN ('', 'single_shop_v1'));
