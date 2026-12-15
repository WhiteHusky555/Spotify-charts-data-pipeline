-- Какая часть потока поступила в raw по каждой партиции.
SELECT _topic, _partition, min(_offset) AS first_offset, max(_offset) AS last_offset,
       count() AS messages, count(_error) AS parse_errors
FROM staging.spotify_raw
GROUP BY _topic, _partition
ORDER BY _topic, _partition;

-- Классификация работает сразу после поступления данных, ещё до запуска ETL.
SELECT if(error_reason = '', 'valid', error_reason) AS result, count() AS rows_count
FROM staging.spotify_classified
GROUP BY result
ORDER BY rows_count DESC;

-- Пример чтения обоих представлений за один полуинтервал (начало, конец].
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

-- Сравнение по времени приёма за последние сутки. Незакрытый батч даёт balanced = 0.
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
