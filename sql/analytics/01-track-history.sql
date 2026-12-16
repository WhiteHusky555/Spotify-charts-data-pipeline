-- Как менялся охват трека по дням? Страна учитывается один раз, даже если пришли два снимка.
-- В примере Die With A Smile. Для другого трека замените spotify_id.
SELECT snapshot_date, markets, top10_markets, best_rank,
       round(100 * top10_markets / markets, 1) AS top10_share_pct
FROM data_marts.track_daily_view
WHERE spotify_id = '2plbrEY59IikOBgBGLjaoe'
ORDER BY snapshot_date DESC;
