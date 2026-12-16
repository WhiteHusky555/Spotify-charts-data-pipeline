-- Возвращает серверные метрики только для завершённых зачётных запросов текущей серии.
SELECT query_id, query_duration_ms, read_rows, read_bytes,
       ProfileEvents['SelectedMarks'] AS selected_marks, projections
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1
  AND startsWith(query_id, {prefix:String})
ORDER BY query_id;
