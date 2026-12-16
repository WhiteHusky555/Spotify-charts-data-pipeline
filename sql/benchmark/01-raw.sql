-- Охват выбранного трека по дням. Обычное представление проверяет сырые строки при чтении.
-- Строки без кода страны исключены во всех вариантах расчёта.
SELECT assumeNotNull(chart_day) AS snapshot_date,
       uniqExact(market_code) AS markets,
       uniqExactIf(market_code, rank_value <= 10) AS top10_markets,
       toUInt8(min(rank_value)) AS best_rank
FROM staging.spotify_classified
WHERE spotify_id = {track:String} AND market_code != '' AND error_reason = ''
GROUP BY chart_day
ORDER BY chart_day
SETTINGS use_query_cache = 0, max_threads = 4;
