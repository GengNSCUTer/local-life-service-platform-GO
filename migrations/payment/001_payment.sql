CREATE TABLE IF NOT EXISTS simulated_payments (
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    amount BIGINT UNSIGNED NOT NULL,
    status ENUM('pending', 'captured', 'refunded') NOT NULL DEFAULT 'pending',
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS payment_callbacks (
    event_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    FOREIGN KEY (payment_id) REFERENCES simulated_payments (payment_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS payment_ledger (
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    kind ENUM('capture', 'refund') NOT NULL,
    reference_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    amount BIGINT UNSIGNED NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (payment_id, kind),
    UNIQUE KEY uq_ledger_reference (kind, reference_id),
    FOREIGN KEY (payment_id) REFERENCES simulated_payments (payment_id)
) ENGINE=InnoDB;
