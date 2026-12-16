-- Сверяет два представления за общий период приёма до запуска ETL.
SELECT 'valid' AS result, count() AS rows_count, countIf(market = 'UNSPECIFIED') AS unknown_market
FROM staging.spotify_valid_view(
    inserted_at_start = '2000-01-01 00:00:00.000',
    inserted_at_end = '2099-12-31 00:00:00.000')
UNION ALL
SELECT 'errors', count(), 0
FROM staging.spotify_errors_view(
    inserted_at_start = '2000-01-01 00:00:00.000',
    inserted_at_end = '2099-12-31 00:00:00.000');
