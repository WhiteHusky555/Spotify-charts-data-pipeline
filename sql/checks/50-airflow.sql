-- Проверки после завершения spotify_incremental_etl_dag. Запросы можно выполнять отдельно.

-- Сколько записей попало в карантин по каждой причине. Только у битого JSON есть ошибка парсера.
SELECT error_reason, count() AS rejected, count(_error) AS parse_errors,
       count(_raw_message) AS saved_messages
FROM staging.spotify_errors
GROUP BY error_reason
ORDER BY rejected DESC, error_reason;

-- Примеры битого JSON с адресами сообщений в Kafka.
SELECT _topic, _partition, _offset, _raw_message, _error
FROM staging.spotify_errors
WHERE error_reason = 'kafka_json_parse_error'
ORDER BY raw_record_inserted_at DESC, _partition, _offset DESC
LIMIT 5;

-- После повторного запуска одна координата должна встречаться только один раз в двух таблицах вместе.
-- Пустой результат означает, что повторов не обнаружено.
SELECT _topic, _partition, _offset, count() AS copies
FROM
(
    SELECT _topic, _partition, _offset FROM storage.spotify_clean
    UNION ALL
    SELECT _topic, _partition, _offset FROM staging.spotify_errors
)
GROUP BY _topic, _partition, _offset
HAVING copies > 1
LIMIT 20;
