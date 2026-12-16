-- Верхняя граница окна в миллисекундах UTC. Оба потока загрузки получат одно значение.
SELECT toUnixTimestamp64Milli(max(record_inserted_at)) FROM staging.spotify_raw
