-- Создаёт таблицу проверенных записей, из которой обе витрины получают данные.
-- Одна запись описывает место трека в чарте конкретного рынка на дату снимка.

CREATE TABLE IF NOT EXISTS storage.spotify_clean
(
    spotify_id String,
    name String,
    artists String,
    daily_rank UInt8,
    daily_movement Int8,
    weekly_movement Int8,
    market LowCardinality(String),
    snapshot_date Date,
    popularity UInt8,
    is_explicit Bool,
    duration_ms UInt32,
    album_name Nullable(String),
    -- Для альбомов до 1970 года нужен Date32.
    album_release_date Nullable(Date32),
    danceability Float64,
    energy Float64,
    key Int8,
    loudness Float64,
    mode UInt8,
    speechiness Float64,
    acousticness Float64,
    instrumentalness Float64,
    liveness Float64,
    valence Float64,
    tempo Float64,
    time_signature UInt8,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_raw_window raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX idx_track spotify_id TYPE bloom_filter(0.01) GRANULARITY 1,
    -- Проекция помогает найти историю одного трека по датам и рынкам.
    PROJECTION by_track
    (
        SELECT spotify_id, snapshot_date, market, daily_rank, popularity, duration_ms
        ORDER BY (spotify_id, snapshot_date, market)
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(snapshot_date)
ORDER BY (market, snapshot_date, spotify_id);
