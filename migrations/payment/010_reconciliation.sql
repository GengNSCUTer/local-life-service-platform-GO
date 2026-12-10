CREATE TABLE payment_bill_files (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    channel VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    merchant_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    bill_date DATE NOT NULL,
    kind ENUM('trade','fund') NOT NULL,
    account VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    sha256 BINARY(32) NOT NULL,
    downloaded_at DATETIME(3) NOT NULL,
    opening_balance BIGINT NULL,
    closing_balance BIGINT NULL,
    total_rows INT UNSIGNED NOT NULL,
    UNIQUE KEY uq_payment_bill_scope (channel, merchant_id, currency, bill_date, kind, account)
) ENGINE=InnoDB;

CREATE TABLE payment_bill_rows (
    file_id BIGINT UNSIGNED NOT NULL,
    row_key VARCHAR(160) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    kind VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    channel_reference VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    local_reference VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payment_reference VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    status VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    amount BIGINT UNSIGNED NOT NULL,
    occurred_at DATETIME(3) NOT NULL,
    fund_direction ENUM('income','expense') NULL,
    fund_balance BIGINT NULL,
    fund_type VARCHAR(128) NULL,
    PRIMARY KEY (file_id, row_key),
    KEY idx_payment_bill_trade_reference (kind, local_reference, channel_reference),
    FOREIGN KEY (file_id) REFERENCES payment_bill_files (id)
) ENGINE=InnoDB;

CREATE TABLE payment_reconciliation_differences (
    difference_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    file_id BIGINT UNSIGNED NOT NULL,
    row_key VARCHAR(160) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    reason VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    detail JSON NOT NULL,
    state ENUM('open','assigned','resolved','closed') NOT NULL DEFAULT 'open',
    owner VARCHAR(96) NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    last_seen_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    KEY idx_payment_difference_file (file_id, state),
    FOREIGN KEY (file_id) REFERENCES payment_bill_files (id)
) ENGINE=InnoDB;

CREATE TABLE payment_accounting_audit (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    subject VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    action VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    operator VARCHAR(96) NOT NULL,
    reason VARCHAR(512) NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3))
) ENGINE=InnoDB;
