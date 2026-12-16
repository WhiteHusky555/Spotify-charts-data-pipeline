-- Сколько адресов из контрольной порции Airflow уже появилось в raw.
SELECT uniqExact(_partition, _offset)
FROM staging.spotify_raw
WHERE _topic = 'spotify_stream'
  AND concat(toString(_partition), ':', toString(_offset)) IN {keys:Array(String)}
