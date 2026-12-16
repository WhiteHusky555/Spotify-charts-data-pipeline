-- Граничные значения второй записи тестового CSV после загрузки в clean.
SELECT acousticness, instrumentalness, loudness, tempo,
       daily_movement, weekly_movement, duration_ms, key
FROM storage.spotify_clean
WHERE spotify_id = '0000000000000000000002';
