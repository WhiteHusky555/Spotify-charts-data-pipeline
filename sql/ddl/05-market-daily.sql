-- Создаёт дневную витрину по рынкам. Она показывает размер чарта, общую длительность
-- подборки, среднюю популярность и распределение длительности треков.

-- Таблица хранит промежуточные итоги по каждому рынку и дню.
CREATE TABLE IF NOT EXISTS data_marts.market_daily
(
    snapshot_date Date,
    market LowCardinality(String),
    -- В AggregateFunction(sum, UInt32) тип UInt32 относится к длительности одного трека в мс.
    -- sumMerge(duration_state) возвращает общую длительность в мс как UInt64.
    entries_state AggregateFunction(count),
    duration_state AggregateFunction(sum, UInt32),
    popularity_state AggregateFunction(avg, UInt8),
    shortest_state AggregateFunction(min, UInt32),
    longest_state AggregateFunction(max, UInt32),
    p95_state AggregateFunction(quantileTDigest(0.95), UInt32)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(snapshot_date)
ORDER BY (market, snapshot_date);

-- При вставке в spotify_clean добавляет итоги по новым записям.
CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_market_daily
TO data_marts.market_daily AS
SELECT
    snapshot_date,
    market,
    countState() AS entries_state,
    sumState(duration_ms) AS duration_state,
    avgState(popularity) AS popularity_state,
    minState(duration_ms) AS shortest_state,
    maxState(duration_ms) AS longest_state,
    quantileTDigestState(0.95)(duration_ms) AS p95_state
FROM storage.spotify_clean
GROUP BY market, snapshot_date;

-- Для отчёта в DBeaver объединяет все порции в одну строку на рынок и день.
CREATE VIEW IF NOT EXISTS data_marts.market_daily_view AS
SELECT
    snapshot_date,
    market,
    countMerge(entries_state) AS chart_entries,
    sumMerge(duration_state) AS total_duration_ms,
    avgMerge(popularity_state) AS avg_popularity,
    minMerge(shortest_state) AS min_duration_ms,
    maxMerge(longest_state) AS max_duration_ms,
    quantileTDigestMerge(0.95)(p95_state) AS p95_duration_ms
FROM data_marts.market_daily
GROUP BY market, snapshot_date;
