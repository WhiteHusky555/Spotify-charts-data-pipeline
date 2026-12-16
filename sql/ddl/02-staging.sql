-- Создаёт две таблицы для разбора входящего потока и поиска причин брака.
-- В spotify_raw попадают все сообщения из Kafka, в том числе битый JSON.

-- Nullable(String) сохраняет исходный текст даже при ошибке формата, а NULL обозначает отсутствие значения.
CREATE TABLE IF NOT EXISTS staging.spotify_raw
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
    time_signature Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
-- Срок хранения в raw составляет 30 дней с момента приёма сообщения.
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

-- В spotify_errors процесс ETL записывает отклонённые строки вместе с причиной отказа.
-- По топику, партиции и смещению можно найти исходное сообщение в Kafka.
CREATE TABLE IF NOT EXISTS staging.spotify_errors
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
    time_signature Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    error_reason LowCardinality(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_errors_window raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (error_reason, raw_record_inserted_at, _partition, _offset);
