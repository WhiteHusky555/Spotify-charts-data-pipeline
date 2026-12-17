"""Проверки графа задач и правил обработки без запущенных сервисов."""

import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import patch

from airflow.exceptions import TaskDeferred
from airflow.models import DagBag


class DagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
        if cls.bag.import_errors:
            raise AssertionError(cls.bag.import_errors)
        cls.watcher = cls.bag.dags["spotify_kafka_watcher_dag"]
        cls.etl = cls.bag.dags["spotify_incremental_etl_dag"]

    def test_graph_and_retries(self):
        for dag in (self.watcher, self.etl):
            self.assertFalse(dag.catchup)
            self.assertEqual(dag.max_active_runs, 1)
            self.assertGreaterEqual(dag.default_args["retries"], 1)
            for key in ("sla", "retry_delay", "on_failure_callback"):
                self.assertTrue(dag.default_args[key])
        self.assertEqual(self.watcher.schedule_interval, "@continuous")
        # Автоматический запуск ETL идёт только через watcher. Проверяем настройки каждой задачи после импорта DAG.
        self.assertIsNone(self.etl.schedule_interval)
        for task in self.etl.tasks:
            with self.subTest(task=task.task_id):
                self.assertEqual(task.retries, 1)
                self.assertEqual(task.retry_delay, timedelta(minutes=2))
                self.assertTrue(task.retry_exponential_backoff)
                self.assertEqual(task.sla, timedelta(minutes=15))
                self.assertIsNotNone(task.on_failure_callback)
        upper = self.etl.get_task("load_group.get_max_raw_inserted_at")
        self.assertIn("max(record_inserted_at)", upper.sql)
        self.assertTrue(upper.do_xcom_push)
        self.assertEqual(self.etl.get_task("load_group.prepare_window").downstream_task_ids, {
            "load_group.load_valid_data", "load_group.load_error_data", "check_results",
        })
        self.assertEqual(self.etl.get_task("check_results").downstream_task_ids, {"notify"})

    def test_deferred_sensor_and_commit(self):
        # Сенсор отдаёт ожидание triggerer и оставляет сообщение следующей задаче.
        sensor = self.watcher.get_task("wait_for_kafka_stream")
        with self.assertRaises(TaskDeferred) as caught:
            sensor.execute(context={})
        self.assertFalse(caught.exception.trigger.commit_offset)
        batch = self.watcher.get_task("consume_microbatch")
        self.assertEqual(batch.commit_cadence, "end_of_operator")
        self.assertTrue(batch.return_apply_function_results)
        trigger = self.watcher.get_task("trigger_incremental_etl_dag")
        self.assertTrue(trigger.wait_for_completion and trigger._defer)
        self.assertEqual(trigger.trigger_dag_id, self.etl.dag_id)

    def test_late_flush(self):
        # Пока ClickHouse получил только часть контрольной порции, окно открывать рано.
        import spotify_incremental_etl_dag as etl
        run = SimpleNamespace(conf={"coordinates": [[0, 7], [1, 4]]})
        with patch.object(etl, "client") as client:
            result = client.return_value.__enter__.return_value.query.return_value
            result.first_row = (1,)
            self.assertFalse(etl.raw_ready(run))
            result.first_row = (2,)
            self.assertTrue(etl.raw_ready(run))
            self.assertTrue(etl.raw_ready(SimpleNamespace(conf={})))
            with self.assertRaises(ValueError):
                etl.raw_ready(SimpleNamespace(conf={"coordinates": [[3, -1]]}))

    def test_incomplete_or_duplicate_load_keeps_checkpoint(self):
        # Отказ одной ветки и дубликат при том же общем количестве не должны закрыть окно.
        import spotify_incremental_etl_dag as etl
        window = {"bounds": {"start_ms": 0, "end_ms": 12},
                  "before": {"clean_rows": 0, "error_rows": 0}}
        with (patch.object(etl, "client"), patch.object(etl, "balance") as stats,
              patch.object(etl, "Variable") as variable):
            for errors, missing in [(0, 1), (1, 1), (2, 0)]:
                stats.return_value = dict(events=2, clean_rows=1, error_rows=errors, missing=missing)
                with self.assertRaises(ValueError):
                    etl.check_results.function(window, 1, errors)
            variable.set.assert_not_called()

    def test_errors_only_window(self):
        # Если все сообщения попали в карантин, окно тоже должно закрыться.
        import spotify_incremental_etl_dag as etl
        window = {"bounds": {"start_ms": 9, "end_ms": 12},
                  "before": {"clean_rows": 0, "error_rows": 0}}
        with (patch.object(etl, "client"), patch.object(etl, "balance") as stats,
              patch.object(etl, "Variable") as variable):
            variable.get.return_value = "10"
            stats.return_value = dict(events=2, clean_rows=0, error_rows=2, missing=0)
            self.assertEqual(etl.check_results.function(window, 0, 2),
                             {"inserted_rows": 0, "inserted_errors": 2})
            variable.set.assert_called_once_with(etl.CHECKPOINT, "12")

    def test_partial_retry_counts_only_new_rows(self):
        # При восстановлении чистые строки уже записаны, осталось загрузить карантин.
        import spotify_incremental_etl_dag as etl
        window = {"bounds": {"start_ms": 0, "end_ms": 12},
                  "before": {"clean_rows": 5, "error_rows": 0}}
        with (patch.object(etl, "client"), patch.object(etl, "balance") as stats,
              patch.object(etl, "Variable") as variable):
            variable.get.return_value = "0"
            stats.return_value = dict(events=6, clean_rows=5, error_rows=1, missing=0)
            with self.assertRaises(ValueError):
                etl.check_results.function(window, 5, 1)
            variable.set.assert_not_called()
            self.assertEqual(etl.check_results.function(window, 0, 1),
                             {"inserted_rows": 0, "inserted_errors": 1})
            variable.set.assert_called_once_with(etl.CHECKPOINT, "12")

    def test_failure_notification(self):
        from spotify_callbacks import alert
        ti = SimpleNamespace(dag_id="spotify", run_id="retry", task_id="load", try_number=2)
        with self.assertLogs(level="ERROR") as log:
            alert({"ti": ti})
        self.assertIn("[ALERT] DAG=spotify run=retry task=load", log.output[0])
