-- Сколько строк хранится после ETL и какие данные получили обе витрины.
SELECT
    (SELECT count() FROM storage.spotify_clean) AS clean_rows,
    (SELECT count() FROM staging.spotify_errors) AS error_rows,
    (SELECT countIf(error_reason = 'kafka_json_parse_error' AND notEmpty(_raw_message))
     FROM staging.spotify_errors) AS broken,
    (SELECT uniqExact(error_reason) FROM staging.spotify_errors) AS reasons,
    (SELECT sum(chart_entries) FROM data_marts.market_daily_view) AS entries,
    (SELECT count() FROM data_marts.track_daily_view) AS known_market_tracks
