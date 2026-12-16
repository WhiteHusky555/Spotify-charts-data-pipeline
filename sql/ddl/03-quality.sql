-- Создаёт три представления для проверки входящих сообщений и отбора строк за период.
-- Они показывают результат проверки при чтении. Перенос в целевые таблицы выполняет ETL.

-- Для каждой записи из raw показывает первую найденную ошибку.
-- Пустое поле error_reason означает, что запись прошла все проверки.
CREATE VIEW IF NOT EXISTS staging.spotify_classified AS
WITH
    -- Int64 вмещает любое входное целое до 10 цифр. При сужении accurateCastOrNull отсекает переполнение.
    (value, target) -> accurateCastOrNull(
        toInt64OrNull(if(match(value, '^-?[0-9]{1,10}$'), value, NULL)), target) AS parse_int,
    -- Decimal128 служит для проверки точности перед записью в четырёхбайтовый Decimal32.
    -- Масштаб 18 покрывает 9 дробных знаков и сдвиг точки ещё на 9 разрядов влево.
    (value, scale) -> if(
        match(value, '^[+-]?[0-9]{1,9}([.][0-9]{1,9})?([eE][+-]?0?[0-9])?$')
        AND toDecimal32OrNull(value, scale) = toDecimal128OrNull(value, 18),
        toDecimal32OrNull(value, scale), NULL) AS parse_decimal,
    value -> ifNull(value BETWEEN 0 AND 1, 0) AS is_unit
SELECT
    *,
    parse_int(daily_rank, 'UInt8') AS rank_value, -- Позиции 1…50 помещаются в беззнаковый байт.
    parse_int(daily_movement, 'Int8') AS day_change, -- Дневной сдвиг от −49 до +49 требует знака.
    parse_int(weekly_movement, 'Int8') AS week_change, -- Недельный сдвиг от −49 до +49 помещается в Int8.
    upper(trimBoth(ifNull(country, ''))) AS market_code,
    toDateOrNull(snapshot_date) AS chart_day,
    parse_int(popularity, 'UInt8') AS popularity_value, -- Оценки от 0 до 100 занимают один байт.
    lower(ifNull(is_explicit, '')) AS explicit_flag,
    parse_int(duration_ms, 'UInt32') AS duration_value, -- Длительность в мс превышает предел UInt16 (65 535).
    toDate32OrNull(nullIf(album_release_date, '')) AS album_day,
    parse_decimal(danceability, 8) AS dance_value, -- Общий масштаб долей точно передаёт все 4 знака в CSV.
    parse_decimal(energy, 8) AS energy_value, -- Масштаб 8 сохраняет малые значения вроде 2.01e-05.
    parse_int(key, 'Int8') AS key_value, -- Знак нужен для кода −1 у неизвестной тональности.
    parse_decimal(loudness, 3) AS loudness_value, -- Источник задаёт громкость в тысячных долях дБ.
    parse_int(mode, 'UInt8') AS mode_value, -- Для кодов лада 0 и 1 достаточно одного байта.
    parse_decimal(speechiness, 8) AS speech_value, -- Общий формат долей сохраняет все 4 дробных знака.
    parse_decimal(acousticness, 8) AS acoustic_value, -- В 3.45e-06 значим восьмой знак после точки.
    parse_decimal(instrumentalness, 8) AS instrumental_value, -- В исходных долях до 8 знаков после точки.
    parse_decimal(liveness, 8) AS live_value, -- Шкала 0…1 и 8 дробных знаков помещаются в Decimal32.
    parse_decimal(valence, 8) AS valence_value, -- Общий масштаб долей покрывает 5 знаков в CSV.
    parse_decimal(tempo, 3) AS tempo_value, -- Темп в CSV задан с точностью до 0,001 BPM.
    parse_int(time_signature, 'UInt8') AS signature_value, -- Коды размера такта 0…7 помещаются в UInt8.
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        _partition > 255, 'invalid_partition', -- В clean номер партиции занимает один байт.
        NOT ifNull(duration_value > 0, 0), 'invalid_duration', -- Переполнение UInt32 даёт NULL ещё в parse_int.
        -- Сравнение с исходной строкой отсекает даты, которые парсер нормализует, например 31 февраля.
        NOT ifNull(toString(chart_day) = snapshot_date, 0), 'invalid_snapshot_date',
        NOT match(ifNull(spotify_id, ''), '^[a-zA-Z0-9]{22}$'), 'invalid_track_id',
        empty(trimBoth(ifNull(name, ''))) OR empty(trimBoth(ifNull(artists, ''))), 'missing_track_metadata',
        -- В CSV встречаются 72 кода страны. Пустой код соответствует рынку UNSPECIFIED.
        market_code != '' AND market_code NOT IN (
            'AE', 'AR', 'AT', 'AU', 'BE', 'BG', 'BO', 'BR', 'BY', 'CA', 'CH', 'CL',
            'CO', 'CR', 'CZ', 'DE', 'DK', 'DO', 'EC', 'EE', 'EG', 'ES', 'FI', 'FR',
            'GB', 'GR', 'GT', 'HK', 'HN', 'HU', 'ID', 'IE', 'IL', 'IN', 'IS', 'IT',
            'JP', 'KR', 'KZ', 'LT', 'LU', 'LV', 'MA', 'MX', 'MY', 'NG', 'NI', 'NL',
            'NO', 'NZ', 'PA', 'PE', 'PH', 'PK', 'PL', 'PT', 'PY', 'RO', 'SA', 'SE',
            'SG', 'SK', 'SV', 'TH', 'TR', 'TW', 'UA', 'US', 'UY', 'VE', 'VN', 'ZA'
        ), 'invalid_market',
        NOT ifNull(rank_value BETWEEN 1 AND 50, 0), 'invalid_rank',
        NOT ifNull(popularity_value BETWEEN 0 AND 100, 0), 'invalid_popularity',
        NOT ifNull(day_change BETWEEN -49 AND 49 AND week_change BETWEEN -49 AND 49, 0),
            'invalid_movement',
        explicit_flag NOT IN ('true', 'false', '0', '1'), 'invalid_explicit',
        NOT arrayAll(x -> is_unit(x), [dance_value, energy_value, speech_value,
            acoustic_value, instrumental_value, live_value, valence_value]), 'invalid_audio_ratio',
        NOT ifNull(key_value BETWEEN -1 AND 11 AND mode_value IN (0, 1)
            AND signature_value BETWEEN 0 AND 7, 0), 'invalid_music_feature',
        NOT ifNull(isNotNull(loudness_value) AND tempo_value >= 0, 0),
            'invalid_audio_measurement',
        notEmpty(ifNull(album_release_date, '')) AND NOT ifNull(toString(album_day) = album_release_date, 0),
            'invalid_album_date',
        ''
    ) AS error_reason
FROM staging.spotify_raw;

-- Порядок полей согласован с INSERT … SELECT * в sql/etl/valid.sql.
-- Обе ветки читают окно (start, end]. В clean попадают только строки с заполненными обязательными полями.
CREATE VIEW IF NOT EXISTS staging.spotify_valid_view AS
SELECT
    toFixedString(assumeNotNull(spotify_id), 22) AS spotify_id, -- В ID ровно 22 символа ASCII по одному байту.
    assumeNotNull(name) AS name,
    assumeNotNull(artists) AS artists,
    assumeNotNull(rank_value) AS daily_rank, -- Место в топ-50 всегда положительно и не превышает 50.
    assumeNotNull(day_change) AS daily_movement, -- Int8 хранит и рост, и падение позиции за день.
    assumeNotNull(week_change) AS weekly_movement, -- Разность двух мест в топ-50 лежит в пределах −49…49.
    toLowCardinality(if(empty(market_code), 'UNSPECIFIED', market_code)) AS market, -- Повторяются 72 кода и UNSPECIFIED.
    assumeNotNull(chart_day) AS snapshot_date,
    assumeNotNull(popularity_value) AS popularity, -- Для шкалы 0…100 достаточно байта.
    toBool(explicit_flag IN ('true', '1')) AS is_explicit,
    assumeNotNull(duration_value) AS duration_ms, -- Длительность достигает 939 666 мс, что больше предела UInt16.
    nullIf(album_name, '') AS album_name,
    album_day AS album_release_date,
    assumeNotNull(dance_value) AS danceability,
    assumeNotNull(energy_value) AS energy,
    assumeNotNull(key_value) AS key, -- Значение −1 требует знакового типа.
    assumeNotNull(loudness_value) AS loudness,
    assumeNotNull(mode_value) AS mode, -- Оба кода лада, 0 и 1, помещаются в байт.
    assumeNotNull(speech_value) AS speechiness,
    assumeNotNull(acoustic_value) AS acousticness,
    assumeNotNull(instrumental_value) AS instrumentalness,
    assumeNotNull(live_value) AS liveness,
    assumeNotNull(valence_value) AS valence,
    assumeNotNull(tempo_value) AS tempo,
    assumeNotNull(signature_value) AS time_signature, -- Коды 0…7 не требуют знака.
    _message_timestamp, _topic,
    toUInt8(_partition) AS _partition, -- В топике три партиции с номерами 0, 1 и 2.
    _offset,
    record_inserted_at AS raw_record_inserted_at
FROM staging.spotify_classified
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND error_reason = '';

-- Порядок полей согласован с INSERT … SELECT * в sql/etl/error.sql.
-- Для ошибок парсинга сохраняются текст сообщения и диагностика Kafka Engine.
CREATE VIEW IF NOT EXISTS staging.spotify_errors_view AS
SELECT
    spotify_id, name, artists, daily_rank, daily_movement, weekly_movement,
    country, snapshot_date, popularity, is_explicit, duration_ms, album_name,
    album_release_date, danceability, energy, key, loudness, mode, speechiness,
    acousticness, instrumentalness, liveness, valence, tempo, time_signature,
    _message_timestamp, _topic, _partition, _offset, _error, _raw_message,
    toLowCardinality(error_reason) AS error_reason, -- Одни и те же коды причин повторяются во многих строках.
    record_inserted_at AS raw_record_inserted_at
FROM staging.spotify_classified
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND error_reason != '';
