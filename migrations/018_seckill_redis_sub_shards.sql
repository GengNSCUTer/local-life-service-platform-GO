SET @add_seckill_redis_sub_shards = IF(
    EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
        AND table_name = 'seckill_activities' AND column_name = 'redis_sub_shards'),
    'SELECT 1',
    'ALTER TABLE seckill_activities ADD COLUMN redis_sub_shards TINYINT UNSIGNED NOT NULL DEFAULT 0, ADD COLUMN redis_ready BOOLEAN NOT NULL DEFAULT FALSE, ADD INDEX idx_seckill_sub_shards (redis_sub_shards)'
);
PREPARE seckill_sub_shards_stmt FROM @add_seckill_redis_sub_shards;
EXECUTE seckill_sub_shards_stmt;
DEALLOCATE PREPARE seckill_sub_shards_stmt;
