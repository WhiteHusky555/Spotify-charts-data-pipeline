-- Сравнивает обе витрины с прямым расчётом по записям storage.spotify_clean.
-- Проверьте, что число групп больше нуля. При совпадении результатов mismatches равно 0.

-- Сверяет показатели чартов по рынкам и дням. Для приблизительного перцентиля
-- отдельно выводит максимальное расхождение в миллисекундах (max_p95_delta_ms).
SELECT
    count() AS market_groups,
    countIf(a.chart_entries = 0 OR b.chart_entries = 0
        OR a.chart_entries != b.chart_entries
        OR a.total_duration_ms != b.total_duration_ms
        OR a.min_duration_ms != b.min_duration_ms
        OR a.max_duration_ms != b.max_duration_ms
        OR abs(a.avg_popularity - b.avg_popularity) > 1e-9) AS mismatches,
    max(abs(a.p95_duration_ms - b.p95_duration_ms)) AS max_p95_delta_ms
FROM
(
    SELECT snapshot_date, market, count() AS chart_entries,
           sum(duration_ms) AS total_duration_ms, avg(popularity) AS avg_popularity,
           min(duration_ms) AS min_duration_ms, max(duration_ms) AS max_duration_ms,
           quantileTDigest(0.95)(duration_ms) AS p95_duration_ms
    FROM storage.spotify_clean
    GROUP BY snapshot_date, market
) AS a
FULL OUTER JOIN data_marts.market_daily_view AS b USING (snapshot_date, market)
SETTINGS join_use_nulls = 0;

-- Сверяет охват трека, попадания в топ-10 и лучшее место по странам с известным кодом.
SELECT count() AS track_groups,
       countIf(a.markets != b.markets OR a.top10_markets != b.top10_markets
           OR a.best_rank != b.best_rank) AS mismatches
FROM
(
    SELECT snapshot_date, spotify_id, uniqExact(market) AS markets,
           uniqExactIf(market, daily_rank <= 10) AS top10_markets, min(daily_rank) AS best_rank
    FROM storage.spotify_clean
    WHERE market != 'UNSPECIFIED'
    GROUP BY snapshot_date, spotify_id
) AS a
FULL OUTER JOIN data_marts.track_daily_view AS b USING (snapshot_date, spotify_id)
SETTINGS join_use_nulls = 0;
