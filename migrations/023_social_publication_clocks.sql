CREATE TABLE IF NOT EXISTS social_publication_clocks (
    shard TINYINT UNSIGNED NOT NULL PRIMARY KEY,
    revision BIGINT UNSIGNED NOT NULL DEFAULT 0
) ENGINE=InnoDB;

INSERT IGNORE INTO social_publication_clocks (shard) VALUES
    (0),(1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12),(13),(14),(15),
    (16),(17),(18),(19),(20),(21),(22),(23),(24),(25),(26),(27),(28),(29),(30),(31);

SET @publication_clock_columns = IF(
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
            AND table_name = 'social_author_revisions' AND column_name = 'publication_revision'),
    'DO 0',
    'ALTER TABLE social_author_revisions ADD COLUMN publication_shard TINYINT UNSIGNED GENERATED ALWAYS AS (MOD(user_id, 32)) VIRTUAL, ADD COLUMN publication_revision BIGINT UNSIGNED NOT NULL DEFAULT 0, ADD INDEX idx_author_publication (publication_shard, publication_revision)'
);
PREPARE publication_clock_stmt FROM @publication_clock_columns;
EXECUTE publication_clock_stmt;
DEALLOCATE PREPARE publication_clock_stmt;
