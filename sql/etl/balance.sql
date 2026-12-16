-- Для каждого адреса Kafka из окна проверяем, сколько раз он попал в целевые таблицы.
-- Повтор одного адреса в raw считается одним событием, в целевых таблицах он недопустим.
SELECT uniqExact(src._topic, src._partition, src._offset) AS events,
       countIf(dst.kind = 1) AS clean_rows,
       countIf(dst.kind = 2) AS error_rows,
       countIf(dst.kind = 0) AS missing
FROM
(
    SELECT DISTINCT _topic, _partition, _offset
    FROM staging.spotify_raw
    WHERE record_inserted_at > fromUnixTimestamp64Milli({start_ms:Int64}, 'Europe/Moscow')
      AND record_inserted_at <= fromUnixTimestamp64Milli({end_ms:Int64}, 'Europe/Moscow')
) AS src
LEFT JOIN
(
    SELECT _topic, _partition, _offset, 1 AS kind FROM storage.spotify_clean
    UNION ALL
    SELECT _topic, _partition, _offset, 2 AS kind FROM staging.spotify_errors
) AS dst USING (_topic, _partition, _offset)
SETTINGS join_use_nulls = 0
