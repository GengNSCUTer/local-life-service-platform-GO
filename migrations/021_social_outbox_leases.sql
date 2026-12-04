SET @add_social_outbox_leases = IF(
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
        AND table_name = 'social_blog_outbox' AND column_name = 'lease_token'),
    'DO 0',
    'ALTER TABLE social_blog_outbox ADD COLUMN due_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), ADD COLUMN lease_token VARCHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL, ADD INDEX idx_social_outbox_due (due_at, blog_id)'
);
PREPARE social_outbox_leases_stmt FROM @add_social_outbox_leases;
EXECUTE social_outbox_leases_stmt;
DEALLOCATE PREPARE social_outbox_leases_stmt;
