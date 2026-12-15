-- Создаёт три представления для проверки входящих сообщений и отбора строк за период.
-- Они показывают результат проверки при чтении. Перенос в целевые таблицы выполняет ETL.

-- Для каждой записи из raw показывает первую найденную ошибку.
-- Пустое поле error_reason означает, что запись прошла все проверки.
CREATE VIEW IF NOT EXISTS staging.spotify_classified AS
WITH
    value -> toInt64OrNull(if(match(value, '^-?[0-9]{1,10}$'), value, NULL)) AS parse_int,
    value -> ifNull(isFinite(value) AND value BETWEEN 0 AND 1, 0) AS is_unit
SELECT
    *,
    parse_int(daily_rank) AS rank_value,
    parse_int(daily_movement) AS day_change,
    parse_int(weekly_movement) AS week_change,
    upper(trimBoth(ifNull(country, ''))) AS market_code,
    toDateOrNull(snapshot_date) AS chart_day,
    parse_int(popularity) AS popularity_value,
    lower(ifNull(is_explicit, '')) AS explicit_flag,
    parse_int(duration_ms) AS duration_value,
    toDate32OrNull(nullIf(album_release_date, '')) AS album_day,
    toFloat64OrNull(danceability) AS dance_value,
    toFloat64OrNull(energy) AS energy_value,
    parse_int(key) AS key_value,
    toFloat64OrNull(loudness) AS loudness_value,
    parse_int(mode) AS mode_value,
    toFloat64OrNull(speechiness) AS speech_value,
    toFloat64OrNull(acousticness) AS acoustic_value,
    toFloat64OrNull(instrumentalness) AS instrumental_value,
    toFloat64OrNull(liveness) AS live_value,
    toFloat64OrNull(valence) AS valence_value,
    toFloat64OrNull(tempo) AS tempo_value,
    parse_int(time_signature) AS signature_value,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        NOT ifNull(duration_value BETWEEN 1 AND 4294967295, 0), 'invalid_duration',
        -- Обратное преобразование отсекает автоматически исправленные даты вроде 31 февраля.
        NOT ifNull(toString(chart_day) = snapshot_date, 0), 'invalid_snapshot_date',
        NOT match(ifNull(spotify_id, ''), '^[a-zA-Z0-9]{22}$'), 'invalid_track_id',
        empty(trimBoth(ifNull(name, ''))) OR empty(trimBoth(ifNull(artists, ''))), 'missing_track_metadata',
        -- В этой версии CSV есть 72 кода страны и отдельные строки без страны.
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
        NOT ifNull(isFinite(loudness_value) AND isFinite(tempo_value) AND tempo_value >= 0, 0),
            'invalid_audio_measurement',
        notEmpty(ifNull(album_release_date, '')) AND NOT ifNull(toString(album_day) = album_release_date, 0),
            'invalid_album_date',
        ''
    ) AS error_reason
FROM staging.spotify_raw;

-- Возвращает проверенные строки для storage.spotify_clean за указанный период приёма.
-- Запись на начальной границе исключается, на конечной входит в результат.
CREATE VIEW IF NOT EXISTS staging.spotify_valid_view AS
SELECT
    assumeNotNull(spotify_id) AS spotify_id,
    assumeNotNull(name) AS name,
    assumeNotNull(artists) AS artists,
    toUInt8(assumeNotNull(rank_value)) AS daily_rank,
    toInt8(assumeNotNull(day_change)) AS daily_movement,
    toInt8(assumeNotNull(week_change)) AS weekly_movement,
    if(empty(market_code), 'UNSPECIFIED', market_code) AS market,
    assumeNotNull(chart_day) AS snapshot_date,
    toUInt8(assumeNotNull(popularity_value)) AS popularity,
    toBool(explicit_flag IN ('true', '1')) AS is_explicit,
    toUInt32(assumeNotNull(duration_value)) AS duration_ms,
    nullIf(album_name, '') AS album_name,
    album_day AS album_release_date,
    assumeNotNull(dance_value) AS danceability,
    assumeNotNull(energy_value) AS energy,
    toInt8(assumeNotNull(key_value)) AS key,
    assumeNotNull(loudness_value) AS loudness,
    toUInt8(assumeNotNull(mode_value)) AS mode,
    assumeNotNull(speech_value) AS speechiness,
    assumeNotNull(acoustic_value) AS acousticness,
    assumeNotNull(instrumental_value) AS instrumentalness,
    assumeNotNull(live_value) AS liveness,
    assumeNotNull(valence_value) AS valence,
    assumeNotNull(tempo_value) AS tempo,
    toUInt8(assumeNotNull(signature_value)) AS time_signature,
    _message_timestamp, _topic, _partition, _offset,
    record_inserted_at AS raw_record_inserted_at
FROM staging.spotify_classified
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND error_reason = '';

-- За тот же период возвращает отклонённые строки для staging.spotify_errors.
-- Сохраняет исходные значения полей, причину отказа и текст битого сообщения.
CREATE VIEW IF NOT EXISTS staging.spotify_errors_view AS
SELECT
    spotify_id, name, artists, daily_rank, daily_movement, weekly_movement,
    country, snapshot_date, popularity, is_explicit, duration_ms, album_name,
    album_release_date, danceability, energy, key, loudness, mode, speechiness,
    acousticness, instrumentalness, liveness, valence, tempo, time_signature,
    _message_timestamp, _topic, _partition, _offset, _error, _raw_message,
    error_reason, record_inserted_at AS raw_record_inserted_at
FROM staging.spotify_classified
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND error_reason != '';
