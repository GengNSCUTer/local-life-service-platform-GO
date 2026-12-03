CREATE TABLE IF NOT EXISTS seckill_redis_transfers_archive (
    id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    source TINYINT UNSIGNED NOT NULL,
    destination TINYINT UNSIGNED NOT NULL,
    quantity INT UNSIGNED NOT NULL,
    state ENUM('done', 'skipped') NOT NULL,
    created_at DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    archived_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_seckill_transfer_archive_voucher (voucher_id, id)
) ENGINE=InnoDB;
