CREATE TABLE catalog_search_sample (
    id BIGINT UNSIGNED PRIMARY KEY,
    name VARCHAR(128) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;
INSERT INTO catalog_search_sample (id, name)
SELECT id, CONCAT(ELT(1 + MOD(id, 7), '广州老字号茶肆', '北京社区小馆', '上海咖啡烘焙',
    '深圳潮汕砂锅粥', '烧鹅·茶餐厅', '热%茶_档', '糖水铺'), ' ', LPAD(id, 5, '0')) FROM tb_shop;
ALTER TABLE catalog_search_sample ADD FULLTEXT KEY idx_ngram (name) WITH PARSER ngram;
SELECT @@ngram_token_size AS token_size;

-- Keep the historical 1..10000 fixture, counts and shallow-page plans.
CREATE TEMPORARY TABLE catalog_sample_guard (
    shops INT CHECK (shops = 10000), first_id BIGINT CHECK (first_id = 1), last_id BIGINT CHECK (last_id = 10000)
);
INSERT INTO catalog_sample_guard SELECT COUNT(*), MIN(id), MAX(id) FROM catalog_search_sample;
CREATE TEMPORARY TABLE catalog_terms (
    n INT PRIMARY KEY, sample VARCHAR(32), term VARCHAR(8)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;
INSERT INTO catalog_terms VALUES
    (1,'two chars','咖啡'), (2,'one char','茶'), (3,'punctuation','鹅·茶'),
    (4,'percent','%'), (5,'underscore','_');

-- Each branch returns the complete set of shop IDs, without pagination.
CREATE TEMPORARY TABLE catalog_hits (
    n INT, id BIGINT UNSIGNED, route VARCHAR(8), PRIMARY KEY (n,id,route)
);
INSERT INTO catalog_hits
SELECT 1,id,'literal' FROM catalog_search_sample WHERE name LIKE '%咖啡%' ESCAPE '!'
UNION ALL SELECT 2,id,'literal' FROM catalog_search_sample WHERE name LIKE '%茶%' ESCAPE '!'
UNION ALL SELECT 3,id,'literal' FROM catalog_search_sample WHERE name LIKE '%鹅·茶%' ESCAPE '!'
UNION ALL SELECT 4,id,'literal' FROM catalog_search_sample WHERE name LIKE '%!%%' ESCAPE '!'
UNION ALL SELECT 5,id,'literal' FROM catalog_search_sample WHERE name LIKE '%!_%' ESCAPE '!';

INSERT INTO catalog_hits
SELECT 1,id,'ngram' FROM catalog_search_sample
    WHERE MATCH(name) AGAINST('"咖啡"' IN BOOLEAN MODE) AND name LIKE '%咖啡%' ESCAPE '!'
UNION ALL SELECT 2,id,'ngram' FROM catalog_search_sample
    WHERE MATCH(name) AGAINST('"茶"' IN BOOLEAN MODE) AND name LIKE '%茶%' ESCAPE '!'
UNION ALL SELECT 3,id,'ngram' FROM catalog_search_sample
    WHERE MATCH(name) AGAINST('"鹅·茶"' IN BOOLEAN MODE) AND name LIKE '%鹅·茶%' ESCAPE '!'
UNION ALL SELECT 4,id,'ngram' FROM catalog_search_sample
    WHERE MATCH(name) AGAINST('"%"' IN BOOLEAN MODE) AND name LIKE '%!%%' ESCAPE '!'
UNION ALL SELECT 5,id,'ngram' FROM catalog_search_sample
    WHERE MATCH(name) AGAINST('"_"' IN BOOLEAN MODE) AND name LIKE '%!_%' ESCAPE '!';

-- Re-run the repository's literal fallback independently, escaping the raw
-- input in the same order as internal/shop/repository.go. Never use the
-- reference IDs to fill holes in the measured result.
INSERT INTO catalog_hits
SELECT t.n, s.id, 'fallback' FROM catalog_terms t CROSS JOIN catalog_search_sample s
WHERE s.name LIKE CONCAT('%', REPLACE(REPLACE(REPLACE(t.term,'!','!!'),'%','!%'),'_','!_'), '%') ESCAPE '!';

-- Per-route totals for the five full-ID queries above. This history is
-- session-local and excludes all reporting queries. Preserve a missing
-- measurement as NULL when statement history is disabled.
CREATE TEMPORARY TABLE catalog_scan AS
SELECT CASE WHEN LOCATE('ngram', SQL_TEXT) > 0 THEN 'ngram'
            WHEN LOCATE('fallback', SQL_TEXT) > 0 THEN 'fallback' ELSE 'literal' END AS route,
       ROWS_EXAMINED
FROM performance_schema.events_statements_history
WHERE THREAD_ID=(SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID=CONNECTION_ID())
  AND SQL_TEXT LIKE 'INSERT INTO catalog_hits%';

CREATE TEMPORARY TABLE catalog_membership AS
SELECT n,id,MAX(route='literal') AS ref_hit,MAX(route='ngram') AS idx_hit,
       MAX(route='fallback') AS fallback_hit
FROM catalog_hits GROUP BY n,id;
SELECT sample, SUM(ref_hit) AS literal_matches, SUM(idx_hit) AS verified_ngram_matches
FROM catalog_terms JOIN catalog_membership USING (n) GROUP BY n,sample ORDER BY n;
EXPLAIN ANALYZE SELECT id FROM catalog_search_sample WHERE name LIKE '%砂锅粥%' ORDER BY id LIMIT 10;
EXPLAIN ANALYZE SELECT id FROM catalog_search_sample WHERE MATCH(name) AGAINST('"砂锅粥"' IN BOOLEAN MODE)
    AND name LIKE '%砂锅粥%' ORDER BY id LIMIT 10;

SELECT routes.route, scans.ROWS_EXAMINED AS five_terms_rows_examined
FROM (SELECT 'literal' AS route UNION ALL SELECT 'ngram' UNION ALL SELECT 'fallback') AS routes
LEFT JOIN catalog_scan scans USING (route);
SELECT sample, SUM(ref_hit > idx_hit) AS ngram_missing, SUM(ref_hit < idx_hit) AS ngram_extra,
       SUM(fallback_hit) AS fallback_matches, SUM(ref_hit > fallback_hit) AS fallback_missing,
       SUM(ref_hit < fallback_hit) AS fallback_extra
FROM catalog_terms JOIN catalog_membership USING (n) GROUP BY n,sample ORDER BY n;
SELECT sample,id,ref_hit,idx_hit,fallback_hit
FROM catalog_terms JOIN catalog_membership USING (n)
WHERE ref_hit <> idx_hit OR ref_hit <> fallback_hit ORDER BY n,id;

CREATE TEMPORARY TABLE catalog_recall_guard (
    terms INT CHECK (terms = 5), differences INT CHECK (differences = 0)
);
INSERT INTO catalog_recall_guard SELECT COUNT(DISTINCT n), SUM(ref_hit <> fallback_hit) FROM catalog_membership;
