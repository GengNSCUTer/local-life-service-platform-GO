SET @add_seckill_redis_rebalance = IF(
    EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
        AND table_name = 'seckill_activities' AND column_name = 'redis_rebalance'),
    'SELECT 1',
    'ALTER TABLE seckill_activities ADD COLUMN redis_rebalance BOOLEAN NOT NULL DEFAULT FALSE, ADD INDEX idx_seckill_redis_rebalance (redis_rebalance, id)'
);
PREPARE seckill_rebalance_stmt FROM @add_seckill_redis_rebalance;
EXECUTE seckill_rebalance_stmt;
DEALLOCATE PREPARE seckill_rebalance_stmt;

CREATE TABLE IF NOT EXISTS seckill_redis_transfers (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    voucher_id BIGINT UNSIGNED NOT NULL,
    source TINYINT UNSIGNED NOT NULL,
    destination TINYINT UNSIGNED NOT NULL,
    quantity INT UNSIGNED NOT NULL,
    state ENUM('pending', 'debited', 'done', 'skipped') NOT NULL DEFAULT 'pending',
    active_voucher BIGINT UNSIGNED GENERATED ALWAYS AS (
        CASE WHEN state IN ('pending', 'debited') THEN voucher_id END
    ) STORED,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uq_seckill_active_transfer (active_voucher),
    KEY idx_seckill_transfer_state (state, id),
    KEY idx_seckill_transfer_voucher (voucher_id, id),
    CONSTRAINT fk_seckill_transfer_activity FOREIGN KEY (voucher_id) REFERENCES seckill_activities (id),
    CHECK (quantity > 0 AND source <> destination)
) ENGINE=InnoDB;
