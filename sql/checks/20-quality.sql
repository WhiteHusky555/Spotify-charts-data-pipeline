-- Проверяет путь сообщений от Kafka до чистой таблицы и карантина.
-- Первые четыре запроса работают сразу после поступления данных в raw.
-- Последние два показывают результат переноса записей в ходе ETL.

-- Сколько сообщений пришло из каждой партиции и сколько из них не удалось разобрать.
SELECT _topic, _partition, min(_offset) AS first_offset, max(_offset) AS last_offset,
       count() AS messages, count(_error) AS parse_errors
FROM staging.spotify_raw
GROUP BY _topic, _partition
ORDER BY _topic, _partition;

-- Сколько записей прошло проверку (valid) и сколько отклонено по каждой причине.
SELECT if(error_reason = '', 'valid', error_reason) AS result, count() AS rows_count
FROM staging.spotify_classified
GROUP BY result
ORDER BY rows_count DESC;

-- По одному примеру каждого вида брака ещё до переноса в карантин.
-- У бизнес-ошибки видны значения полей, у битого JSON — сообщение и ошибка парсера.
SELECT error_reason, _partition, _offset,
       duration_ms, snapshot_date, spotify_id, artists, country, daily_rank, popularity,
       daily_movement, is_explicit, danceability, key, tempo, album_release_date,
       _error, _raw_message
FROM staging.spotify_classified
WHERE error_reason != ''
ORDER BY error_reason, record_inserted_at DESC, _partition, _offset DESC
LIMIT 1 BY error_reason;

-- Сколько записей за выбранный период должны попасть в чистую таблицу и карантин.
-- Значения времени задаются в часовом поясе Europe/Moscow.
SELECT 'valid' AS result, count() AS rows_count
FROM staging.spotify_valid_view(
    inserted_at_start = '2000-01-01 00:00:00.000',
    inserted_at_end = '2099-12-31 00:00:00.000')
UNION ALL
SELECT 'errors', count()
FROM staging.spotify_errors_view(
    inserted_at_start = '2000-01-01 00:00:00.000',
    inserted_at_end = '2099-12-31 00:00:00.000');

-- Последние отклонённые сообщения с адресом в Kafka и данными для разбора.
SELECT raw_record_inserted_at, _topic, _partition, _offset, error_reason,
       spotify_id, daily_rank, duration_ms, _error, _raw_message
FROM staging.spotify_errors
ORDER BY raw_record_inserted_at DESC, _partition, _offset DESC
LIMIT 20;

-- Сверяет порции за последние сутки. При balanced = 1 число входящих строк совпало
-- с суммой чистых и отклонённых. До завершения ETL значение 0 возможно и без потери данных.
SELECT raw_record_inserted_at,
       sum(incoming) AS raw_rows, sum(accepted) AS clean_rows, sum(rejected) AS error_rows,
       raw_rows = clean_rows + error_rows AS balanced
FROM
(
    SELECT record_inserted_at AS raw_record_inserted_at, count() AS incoming, 0 AS accepted, 0 AS rejected
    FROM staging.spotify_raw
    WHERE record_inserted_at >= now() - INTERVAL 1 DAY
    GROUP BY record_inserted_at
    UNION ALL
    SELECT raw_record_inserted_at, 0, count(), 0
    FROM storage.spotify_clean
    WHERE raw_record_inserted_at >= now() - INTERVAL 1 DAY
    GROUP BY raw_record_inserted_at
    UNION ALL
    SELECT raw_record_inserted_at, 0, 0, count()
    FROM staging.spotify_errors
    WHERE raw_record_inserted_at >= now() - INTERVAL 1 DAY
    GROUP BY raw_record_inserted_at
)
GROUP BY raw_record_inserted_at
ORDER BY raw_record_inserted_at DESC
LIMIT 20;
