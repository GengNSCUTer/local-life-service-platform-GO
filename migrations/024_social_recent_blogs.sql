SET @recent_blog_index = IF(
    EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema = DATABASE()
            AND table_name = 'tb_blog' AND index_name = 'idx_blog_recent'),
    'DO 0',
    'CREATE INDEX idx_blog_recent ON tb_blog (create_time DESC, id DESC, user_id)'
);
PREPARE recent_blog_stmt FROM @recent_blog_index;
EXECUTE recent_blog_stmt;
DEALLOCATE PREPARE recent_blog_stmt;
