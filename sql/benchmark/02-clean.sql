-- Тот же расчёт по типизированным строкам. Для проверки включайте оптимизации по одной.
-- Индекс отсеивает гранулы, проекция предлагает другой порядок сортировки по треку.
SELECT snapshot_date,
       uniqExact(toString(market)) AS markets,
       uniqExactIf(toString(market), daily_rank <= 10) AS top10_markets,
       min(daily_rank) AS best_rank
FROM storage.spotify_clean
WHERE spotify_id = {track:String} AND market != 'UNSPECIFIED'
GROUP BY snapshot_date
ORDER BY snapshot_date
SETTINGS use_query_cache = 0, max_threads = 4;
