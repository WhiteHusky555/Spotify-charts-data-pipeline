-- Переносит в карантин только те сообщения, которые ещё не были записаны.
-- Повторная доставка одного сообщения Kafka не должна увеличивать итоговые показатели.
INSERT INTO staging.spotify_errors
SELECT *, now64(3, 'Europe/Moscow') AS record_inserted_at
FROM staging.spotify_errors_view(
    inserted_at_start = fromUnixTimestamp64Milli({start_ms:Int64}, 'Europe/Moscow'),
    inserted_at_end = fromUnixTimestamp64Milli({end_ms:Int64}, 'Europe/Moscow')
)
WHERE (_topic, _partition, _offset) NOT IN (
    SELECT _topic, _partition, _offset FROM staging.spotify_errors
)
LIMIT 1 BY _topic, _partition, _offset
