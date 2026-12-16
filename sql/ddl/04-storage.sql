-- Создаёт таблицу проверенных записей, из которой обе витрины получают данные.
-- Одна запись описывает место трека в чарте конкретного рынка на дату снимка.

CREATE TABLE IF NOT EXISTS storage.spotify_clean
(
    spotify_id FixedString(22), -- Проверенный ID всегда занимает 22 байта ASCII, поэтому длина строки не хранится отдельно.
    name String,
    artists String,
    daily_rank UInt8, -- Для позиций 1…50 достаточно одного беззнакового байта.
    daily_movement Int8, -- Разность двух мест в топ-50 лежит в диапазоне −49…49.
    weekly_movement Int8, -- Сдвиг за неделю принимает оба знака и не превышает 49 по модулю.
    market LowCardinality(String),
    snapshot_date Date,
    popularity UInt8, -- Вся шкала популярности 0…100 помещается в один байт.
    is_explicit Bool,
    duration_ms UInt32, -- Максимум в CSV — 939 666 мс. Предел UInt16 — 65 535 мс.
    album_name Nullable(String),
    -- Date32 охватывает релизы до 1970 года, а Nullable сохраняет пропуски в дате.
    album_release_date Nullable(Date32),
    danceability Decimal(9, 8), -- Общий тип семи долей хранит до 8 дробных знаков в 4 байтах.
    energy Decimal(9, 8), -- Масштаб 8 точно сохраняет малые значения энергии, например 0.0000201.
    key Int8, -- Код −1 для неизвестной тональности и коды нот 0…11 помещаются в Int8.
    loudness Decimal(9, 3), -- Громкость бывает отрицательной и задана с точностью до 0,001 дБ.
    mode UInt8, -- Для двух кодов лада достаточно байта. 0 — минор, 1 — мажор.
    speechiness Decimal(9, 8), -- Единый формат долей покрывает все 4 дробных знака в исходных данных.
    acousticness Decimal(9, 8), -- Значение 0.00000345 требует восьми знаков после точки.
    instrumentalness Decimal(9, 8), -- Исходная оценка может содержать до 8 знаков после точки.
    liveness Decimal(9, 8), -- Для шкалы 0…1 достаточно одной целой цифры, остальные 8 отведены под дробную часть.
    valence Decimal(9, 8), -- Общий масштаб долей сохраняет все 5 дробных знаков исходной оценки.
    tempo Decimal(9, 3), -- В CSV темп задан до тысячных долей удара в минуту, например 236.089.
    time_signature UInt8, -- Диапазон кодов 0…7 помещается в один беззнаковый байт.
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt8, -- У топика три партиции, поэтому для номеров 0, 1 и 2 достаточно байта.
    _offset UInt64, -- Смещение растёт с каждым сообщением в партиции и может превысить предел UInt32.
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_raw_window raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX idx_track spotify_id TYPE bloom_filter(0.01) GRANULARITY 1,
    -- Для запросов по spotify_id проекция даёт альтернативу сортировке по рынку.
    PROJECTION by_track
    (
        SELECT spotify_id, snapshot_date, market, daily_rank, popularity, duration_ms
        ORDER BY (spotify_id, snapshot_date, market)
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(snapshot_date)
ORDER BY (market, snapshot_date, spotify_id);
