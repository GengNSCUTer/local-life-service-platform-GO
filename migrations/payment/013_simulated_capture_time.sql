-- Legacy captures have no authoritative channel time. Leave them unknown.
ALTER TABLE simulated_channel_payments
    ADD COLUMN captured_at DATETIME(3) NULL;
