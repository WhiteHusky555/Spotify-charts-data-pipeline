-- Охват трека по странам на дату снимка. Одна страна учитывается один раз.
CREATE TABLE IF NOT EXISTS data_marts.track_daily
(
    snapshot_date Date,
    spotify_id String,
    markets_state AggregateFunction(uniqExact, String),
    top10_state AggregateFunction(uniqExactIf, String, UInt8),
    best_rank_state AggregateFunction(min, UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(snapshot_date)
ORDER BY (spotify_id, snapshot_date);

-- Чарт без кода страны сохраняется в первой витрине и не увеличивает охват.
CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_track_daily
TO data_marts.track_daily AS
SELECT
    snapshot_date,
    spotify_id,
    uniqExactState(toString(market)) AS markets_state,
    uniqExactIfState(toString(market), daily_rank <= 10) AS top10_state,
    minState(daily_rank) AS best_rank_state
FROM storage.spotify_clean
WHERE market != 'UNSPECIFIED'
GROUP BY spotify_id, snapshot_date;

CREATE VIEW IF NOT EXISTS data_marts.track_daily_view AS
SELECT
    snapshot_date,
    spotify_id,
    uniqExactMerge(markets_state) AS markets,
    uniqExactIfMerge(top10_state) AS top10_markets,
    minMerge(best_rank_state) AS best_rank
FROM data_marts.track_daily
GROUP BY spotify_id, snapshot_date;
