-- Показывает два дневных отчёта Spotify. Результаты появятся после загрузки в spotify_clean.

-- Для каждого рынка выводит размер чарта, длительность подборки в минутах,
-- среднюю популярность и 95-й перцентиль длительности треков в минутах.
SELECT snapshot_date, market, chart_entries,
       round(total_duration_ms / 60000, 2) AS playlist_minutes,
       round(avg_popularity, 2) AS avg_popularity,
       round(p95_duration_ms / 60000, 2) AS p95_minutes
FROM data_marts.market_daily_view
ORDER BY snapshot_date DESC, market
LIMIT 20;

-- Для каждого трека показывает число стран, где он вошёл в чарт и в топ-10, и лучшее место.
SELECT snapshot_date, spotify_id, markets, top10_markets, best_rank
FROM data_marts.track_daily_view
ORDER BY snapshot_date DESC, top10_markets DESC, markets DESC, spotify_id
LIMIT 20;
