ALTER TABLE payment_journals
    ADD INDEX idx_payment_journal_payment (payment_id, id);
