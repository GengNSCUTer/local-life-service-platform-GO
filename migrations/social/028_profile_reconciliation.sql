CREATE TABLE social_profile_reconciliation_runs (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    snapshot_at DATETIME(3) NOT NULL,
    snapshot_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    result JSON NOT NULL,
    completed_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    KEY idx_profile_reconcile_completed (completed_at)
) ENGINE=InnoDB;

CREATE TABLE social_profile_apply_delay (
    kafka_partition INT PRIMARY KEY,
    delay_seconds DOUBLE NOT NULL
) ENGINE=InnoDB;
