-- Все таблицы и представления проекта с их движками и ключами.
SELECT database, name, engine, partition_key, sorting_key
FROM system.tables
WHERE database IN ('staging', 'storage', 'data_marts')
ORDER BY database, name;

-- Индексы по времени загрузки и идентификатору трека.
SELECT database, table, name, type_full, expr, granularity
FROM system.data_skipping_indices
WHERE database IN ('staging', 'storage')
ORDER BY table, name;

-- Альтернативный порядок чтения по треку.
SHOW CREATE TABLE storage.spotify_clean;

-- До загрузки данных проекция есть в DDL, а физических частей ещё нет.
SELECT name, count() AS active_parts, sum(rows) AS projected_rows
FROM system.projection_parts
WHERE database = 'storage' AND table = 'spotify_clean' AND active
GROUP BY name;

-- TTL сырого слоя и параметры подключения Kafka.
SHOW CREATE TABLE staging.spotify_raw;
SHOW CREATE TABLE staging.spotify_queue;
