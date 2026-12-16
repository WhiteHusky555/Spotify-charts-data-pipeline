-- Подключает ClickHouse к топику spotify_stream и запускает приём сообщений в spotify_raw.
-- Приём сообщений начинается после создания очереди и подключения MV к таблице raw.

-- Читает сообщения из Kafka и сопоставляет поля JSON с колонками чарта.
-- Nullable(String) сохраняет пропуски и исходную запись чисел до проверки формата.
CREATE TABLE IF NOT EXISTS staging.spotify_queue
(
    spotify_id Nullable(String),
    name Nullable(String),
    artists Nullable(String),
    daily_rank Nullable(String),
    daily_movement Nullable(String),
    weekly_movement Nullable(String),
    country Nullable(String),
    snapshot_date Nullable(String),
    popularity Nullable(String),
    is_explicit Nullable(String),
    duration_ms Nullable(String),
    album_name Nullable(String),
    album_release_date Nullable(String),
    danceability Nullable(String),
    energy Nullable(String),
    key Nullable(String),
    loudness Nullable(String),
    mode Nullable(String),
    speechiness Nullable(String),
    acousticness Nullable(String),
    instrumentalness Nullable(String),
    liveness Nullable(String),
    valence Nullable(String),
    tempo Nullable(String),
    time_signature Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'spotify_stream',
    kafka_group_name = 'clickhouse_spotify_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream',
    kafka_num_consumers = 1,
    kafka_flush_interval_ms = 5000,
    kafka_max_block_size = 10000;

-- Записывает в raw данные и адрес каждого сообщения в Kafka.
-- При ошибке разбора сохраняет исходный текст в _raw_message и объяснение в _error.
CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_spotify_kafka
TO staging.spotify_raw AS
SELECT
    spotify_id, name, artists, daily_rank, daily_movement, weekly_movement,
    country, snapshot_date, popularity, is_explicit, duration_ms, album_name,
    album_release_date, danceability, energy, key, loudness, mode, speechiness,
    acousticness, instrumentalness, liveness, valence, tempo, time_signature,
    toTimeZone(_timestamp_ms, 'Europe/Moscow') AS _message_timestamp,
    _topic, _partition, _offset,
    nullIf(_error, '') AS _error,
    nullIf(_raw_message, '') AS _raw_message,
    now64(3, 'Europe/Moscow') AS record_inserted_at
FROM staging.spotify_queue;
