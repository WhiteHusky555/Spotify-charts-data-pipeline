-- На каких рынках треки в чарте в среднем длиннее?
-- Дневные значения взвешены по числу записей. Дни с неполным чартом остаются видны.
SELECT toStartOfMonth(snapshot_date) AS month, market,
       count() AS days_observed, countIf(chart_entries != 50) AS days_not_50,
       sum(chart_entries) AS entries,
       round(sum(total_duration_ms) / entries / 1000, 1) AS avg_seconds,
       round(sum(avg_popularity * chart_entries) / entries, 2) AS avg_track_popularity
FROM data_marts.market_daily_view
WHERE market != 'UNSPECIFIED'
GROUP BY month, market
ORDER BY month DESC, avg_seconds DESC, market;
