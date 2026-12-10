ALTER TABLE payment_ledger ADD COLUMN channel_occurred_at DATETIME(3) NULL;

CREATE TABLE payment_accounting_merchants (
    channel VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    merchant_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL
) ENGINE=InnoDB;

CREATE TABLE payment_journals (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    channel VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    merchant_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    source ENUM('operational','fund_bill','reversal') NOT NULL,
    action VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    action_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
    reversal_of BIGINT UNSIGNED NULL UNIQUE,
    occurred_at DATETIME(3) NOT NULL,
    recorded_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    UNIQUE KEY uq_payment_journal_action (channel, merchant_id, currency, source, action, action_id),
    KEY idx_payment_journal_day (channel, currency, source, action, occurred_at),
    FOREIGN KEY (reversal_of) REFERENCES payment_journals (id)
) ENGINE=InnoDB;

CREATE TABLE payment_journal_lines (
    journal_id BIGINT UNSIGNED NOT NULL,
    line_no TINYINT UNSIGNED NOT NULL,
    account VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    side ENUM('debit','credit') NOT NULL,
    amount BIGINT UNSIGNED NOT NULL CHECK (amount > 0),
    PRIMARY KEY (journal_id, line_no),
    FOREIGN KEY (journal_id) REFERENCES payment_journals (id)
) ENGINE=InnoDB;

CREATE TABLE payment_accounting_imports (
    source VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    imported_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
    source_rows BIGINT UNSIGNED NOT NULL
) ENGINE=InnoDB;

DELIMITER $$
CREATE TRIGGER payment_accounting_ledger_insert AFTER INSERT ON payment_ledger FOR EACH ROW
BEGIN
    IF NEW.amount > 0 THEN
        IF EXISTS (SELECT 1 FROM payment_attempts p WHERE p.payment_id=NEW.payment_id AND p.channel='wechatpay') AND
           NOT EXISTS (SELECT 1 FROM payment_accounting_merchants WHERE channel='wechatpay') THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='WeChat accounting merchant is not initialized';
        END IF;
        INSERT INTO payment_journals (channel, merchant_id, currency, source, action, action_id, payment_id, occurred_at)
        SELECT p.channel, COALESCE(m.merchant_id,''), p.currency, 'operational', NEW.kind, NEW.reference_id, NEW.payment_id,
            COALESCE(NEW.channel_occurred_at,UTC_TIMESTAMP(3))
        FROM payment_attempts p LEFT JOIN payment_accounting_merchants m ON p.channel=m.channel WHERE p.payment_id = NEW.payment_id;
        INSERT INTO payment_journal_lines (journal_id, line_no, account, side, amount)
        VALUES (LAST_INSERT_ID(), 1, IF(NEW.kind='capture','channel_receivable','customer_funds'), 'debit', NEW.amount),
               (LAST_INSERT_ID(), 2, IF(NEW.kind='capture','customer_funds','channel_receivable'), 'credit', NEW.amount);
    END IF;
END$$
DELIMITER ;
