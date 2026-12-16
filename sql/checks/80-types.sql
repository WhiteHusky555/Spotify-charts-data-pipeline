-- Сверка физических таблиц, обычных представлений и MV до и после загрузки.
-- Параметризованные VIEW не имеют фиксированного списка полей в system.columns.
SELECT database, table, name, type
FROM system.columns
WHERE database IN ('staging', 'storage', 'data_marts')
ORDER BY database, table, position;
