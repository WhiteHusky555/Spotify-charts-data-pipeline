-- Проверяет, какие объекты ClickHouse созданы после запуска стенда.
-- Эти запросы можно выполнять в DBeaver до первой отправки данных.

-- Показывает таблицы и представления трёх слоёв, их движки и ключи.
SELECT database, name, engine, partition_key, sorting_key
FROM system.tables
WHERE database IN ('staging', 'storage', 'data_marts')
ORDER BY database, name;

-- Индексы по времени загрузки и идентификатору трека.
SELECT database, table, name, type_full, expr, granularity
FROM system.data_skipping_indices
WHERE database IN ('staging', 'storage')
ORDER BY table, name;

-- Показывает определение чистой таблицы и проекцию by_track для истории трека.
SHOW CREATE TABLE storage.spotify_clean;

-- Показывает, сколько строк хранит проекция. До первой загрузки результат будет пустым.
SELECT name, count() AS active_parts, sum(rows) AS projected_rows
FROM system.projection_parts
WHERE database = 'storage' AND table = 'spotify_clean' AND active
GROUP BY name;

-- Показывает срок хранения сообщений в raw.
SHOW CREATE TABLE staging.spotify_raw;

-- Показывает, откуда ClickHouse читает сообщения и в какой группе Kafka работает.
SHOW CREATE TABLE staging.spotify_queue;
