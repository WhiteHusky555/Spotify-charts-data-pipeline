-- Возвращает зачётные запросы последней серии Python на этом сервере.
-- Сверьте query_id с runs.csv. Журнал обновляется с задержкой в несколько секунд.
WITH (
    SELECT argMax(substring(query_id, 1, 41), event_time_microseconds)
    FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query = 1 AND startsWith(query_id, 'spotify-')
      AND match(query_id, '^spotify-[0-9a-f]{32}-[0-9]{4}-')
) AS last_series
SELECT query_id, query_duration_ms, read_rows, read_bytes,
       ProfileEvents['SelectedMarks'] AS selected_marks, projections
FROM system.query_log
WHERE last_series != '' AND startsWith(query_id, last_series)
  AND type = 'QueryFinish' AND is_initial_query = 1
ORDER BY event_time_microseconds;
