-- Читает дневной охват трека из витрины. Представление объединяет состояния агрегатов через -Merge.
SELECT snapshot_date, markets, top10_markets, best_rank
FROM data_marts.track_daily_view
WHERE spotify_id = {track:String}
ORDER BY snapshot_date
SETTINGS use_query_cache = 0, max_threads = 4;
