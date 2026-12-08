SET @add_payment_status = IF(
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
            AND table_name = 'seckill_orders' AND column_name = 'payment_status'),
    'DO 0',
    'ALTER TABLE seckill_orders ADD COLUMN payment_status VARCHAR(16) NOT NULL DEFAULT ''unpaid'''
);
PREPARE add_payment_status_stmt FROM @add_payment_status;
EXECUTE add_payment_status_stmt;
DEALLOCATE PREPARE add_payment_status_stmt;

CREATE TABLE IF NOT EXISTS trade_payments (
    order_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
    payment_id VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    amount BIGINT UNSIGNED NOT NULL,
    FOREIGN KEY (order_id) REFERENCES seckill_orders (id)
) ENGINE=InnoDB;
