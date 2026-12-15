-- По одному рынку за день. Длительности выводим в минутах.
SELECT snapshot_date, market, chart_entries,
       round(total_duration_ms / 60000, 2) AS playlist_minutes,
       round(avg_popularity, 2) AS avg_popularity,
       round(p95_duration_ms / 60000, 2) AS p95_minutes
FROM data_marts.market_daily_view
ORDER BY snapshot_date DESC, market
LIMIT 20;

-- На скольких рынках трек появился в чарте и сколько раз попал в топ-10.
SELECT snapshot_date, spotify_id, markets, top10_markets, best_rank
FROM data_marts.track_daily_view
ORDER BY snapshot_date DESC, top10_markets DESC, markets DESC, spotify_id
LIMIT 20;
