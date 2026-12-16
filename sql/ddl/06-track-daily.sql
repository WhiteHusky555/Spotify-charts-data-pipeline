-- Создаёт дневную витрину по трекам. Показывает, в скольких странах трек попал
-- в чарт и в первую десятку, а также какое место было лучшим за день.

-- Таблица хранит промежуточные итоги по каждому треку и дню.
CREATE TABLE IF NOT EXISTS data_marts.track_daily
(
    snapshot_date Date,
    spotify_id FixedString(22), -- ID занимает ровно 22 байта, как и ключ трека в spotify_clean.
    markets_state AggregateFunction(uniqExact, String),
    top10_state AggregateFunction(uniqExactIf, String, UInt8),
    best_rank_state AggregateFunction(min, UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(snapshot_date)
ORDER BY (spotify_id, snapshot_date);

-- Добавляет в расчёт новые записи из spotify_clean с известной страной.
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

-- Для отчёта в DBeaver объединяет порции за день и учитывает каждую страну один раз.
CREATE VIEW IF NOT EXISTS data_marts.track_daily_view AS
SELECT
    snapshot_date,
    spotify_id,
    uniqExactMerge(markets_state) AS markets,
    uniqExactIfMerge(top10_state) AS top10_markets,
    minMerge(best_rank_state) AS best_rank
FROM data_marts.track_daily
GROUP BY spotify_id, snapshot_date;
