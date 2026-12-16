-- Сравните Granules у idx_raw_window для широкого окна и последней метки загрузки.
-- Если одна метка встречается в каждой грануле, minmax не сократит чтение.
EXPLAIN indexes = 1
SELECT sum(duration_ms)
FROM storage.spotify_clean
WHERE raw_record_inserted_at >= toDateTime64('2000-01-01 00:00:00', 3, 'Europe/Moscow')
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 1;

-- Метка загрузки относится к приёму сообщения, а не к дате чарта.
EXPLAIN indexes = 1
SELECT sum(duration_ms)
FROM storage.spotify_clean
WHERE raw_record_inserted_at = (SELECT max(raw_record_inserted_at) FROM storage.spotify_clean)
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 1;
