-- Фиксирует объём стенда до и после замеров, чтобы заметить поступление новых порций.
SELECT version() AS server_version,
       (SELECT count() FROM staging.spotify_raw) AS raw_rows,
       (SELECT count() FROM storage.spotify_clean) AS clean_rows,
       (SELECT count() FROM staging.spotify_errors) AS error_rows;
