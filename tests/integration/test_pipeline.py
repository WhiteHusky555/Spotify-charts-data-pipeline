"""Проверяет доставку тестовых чартов через настоящие Kafka и ClickHouse."""

import csv
import hashlib
import os
import tempfile
import time
import unittest
from collections import Counter
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import clickhouse_connect
from confluent_kafka import Consumer, TopicPartition

import airflow_api
from scripts import benchmark, stream_generator as gen


HERE = Path(__file__).parent
REASONS = (
    "invalid_duration", "invalid_snapshot_date", "invalid_track_id",
    "missing_track_metadata", "invalid_market", "invalid_rank",
    "invalid_popularity", "invalid_movement", "invalid_explicit",
    "invalid_audio_ratio", "invalid_music_feature", "invalid_audio_measurement",
    "invalid_album_date",
)


def make_sample(path):
    # Из вымышленного трека готовим 130 различимых записей. У первой нет кода страны.
    with (HERE.parent / "fixtures/track.csv").open(encoding="utf-8", newline="") as file:
        template = next(csv.DictReader(file))
    rows = [dict(template, spotify_id=f"{i:022d}", country="" if i == 1 else "DE")
            for i in range(1, 131)]
    # Проверяем границы целых и малые доли в научной записи на пути через Kafka.
    rows[1].update(acousticness="3.45e-06", instrumentalness="0.00000001",
                   loudness="-54.341", tempo="236.089", daily_movement="-49",
                   weekly_movement="49", duration_ms="939666", key="-1")
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=template.keys())
        writer.writeheader()
        writer.writerows(rows)
    return rows


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Все проверки читают один поток, отправленный двумя последовательными порциями.
        cls.client = clickhouse_connect.get_client(
            host="clickhouse", username=os.environ["LAB_USER"], password=os.environ["LAB_PASSWORD"],
        )
        cls.addClassCleanup(cls.client.close)
        query = (HERE / "messages.sql").read_text()
        if cls.client.query(query).row_count:
            raise RuntimeError("Для теста нужна пустая таблица spotify_raw")

        cls.first_watcher = airflow_api.wait_for_sensor()
        if airflow_api.api(airflow_api.ETL)["dag_runs"]:
            raise AssertionError("ETL запустился до первого сообщения Kafka")
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "charts.csv"
            cls.expected = make_sample(source)
            (root / "dataset.sha256").write_text(hashlib.sha256(source.read_bytes()).hexdigest())
            with patch.multiple(gen, SCRIPTS=root, STATE=root, CSV=source):
                for args in ([], ["--count", "30"]):
                    with patch("sys.argv", ["generator", *args]):
                        gen.main()

        # ClickHouse получает события блоками. Ждём появления данных с ограничением по времени.
        deadline = time.monotonic() + 60
        while True:
            cls.events = list(cls.client.query(query).named_results())
            if len(cls.events) >= 148:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(f"За 60 секунд в raw пришло {len(cls.events)} из 148 сообщений")
            time.sleep(1)

    def test_partition_offsets(self):
        # Проверяем каждую координату, чтобы заметить пропуски и повторы.
        self.assertEqual(len(self.events), 148)
        self.assertEqual(Counter(row["_partition"] for row in self.events), {0: 50, 1: 49, 2: 49})
        for i, row in enumerate(self.events):
            self.assertEqual((row["_topic"], row["_partition"], row["_offset"]),
                             ("spotify_stream", i % 3, i // 3))

    def test_originals(self):
        # Сравниваем все 25 полей каждой принятой записи с исходным CSV.
        self.assertEqual(len(self.expected[0]), 25)
        actual = [{key: row[key] for key in self.expected[0]}
                  for row in self.events if row["error_reason"] == ""]
        self.assertEqual(actual, self.expected)

    def test_business_errors(self):
        # Каждая подмена должна попасть именно в свою ветку классификатора.
        dirty = [r for r in self.events if r["error_reason"] and r["_error"] is None]
        self.assertEqual([r["error_reason"] for r in dirty], list(REASONS))
        for row, original in zip(dirty, self.expected[9::10], strict=True):
            self.assertEqual(sum(row[k] != v for k, v in original.items()), 1)

    def test_broken_json(self):
        # Сохраняются и сообщение с ошибкой синтаксиса, и объяснение парсера.
        broken = [r for r in self.events if r["error_reason"] == "kafka_json_parse_error"]
        self.assertEqual(len(broken), 5)
        for i, row in enumerate(broken, 1):
            self.assertTrue(row["_error"])
            self.assertEqual(row["_raw_message"], f'{{"spotify_id":!{25 * i}}}')

    def test_quality_window(self):
        # Вся порция распределяется по двум представлениям, пустая страна допустима.
        result = self.client.query((HERE / "window.sql").read_text()).result_rows
        self.assertCountEqual(result, [("valid", 130, 1), ("errors", 18, 0)])

    def test_airflow_and_repeat(self):
        # Оба DAG должны завершить обработку, а watcher снова перейти к ожиданию.
        runs, received = airflow_api.wait_for_batch(len(self.events))
        self.assertCountEqual(received, [[r["_partition"], r["_offset"]] for r in self.events])
        airflow_api.wait_for_sensor(exclude=self.first_watcher)
        # Читаем подтверждённые смещения, не вступая в группу и не забирая сообщения.
        for group in ("clickhouse_spotify_group", "airflow_kafka_watcher_group"):
            consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": group,
                                 "enable.auto.commit": False})
            try:
                parts = [TopicPartition("spotify_stream", i) for i in range(3)]
                for part in consumer.committed(parts, timeout=10):
                    _, end = consumer.get_watermark_offsets(part, timeout=10)
                    self.assertEqual(part.offset, end, f"{group}, партиция {part.partition}")
            finally:
                consumer.close()

        totals = Counter()
        for run in runs:
            self.assertTrue(run["conf"].get("coordinates"), "ETL запустился без сигнала watcher")
            if run["state"] == "success":
                totals.update(airflow_api.result(run))
        self.assertEqual(totals, {"inserted_rows": 130, "inserted_errors": 18})

        # Вторая обработка не должна увеличивать ни таблицы, ни показатели витрин.
        sql = (HERE / "loaded.sql").read_text()
        expected = (130, 18, 5, 14, 130, 129)
        self.assertEqual(self.client.query(sql).first_row, expected)
        self.assertEqual(airflow_api.rerun(), {"inserted_rows": 0, "inserted_errors": 0})
        self.assertEqual(self.client.query(sql).first_row, expected)

    def test_benchmark(self):
        # Ждём переноса строк, даже если этот тест запустили отдельно от проверки DAG.
        airflow_api.wait_for_batch(len(self.events))
        client = benchmark.ClickHouse("clickhouse", os.environ["LAB_USER"], os.environ["LAB_PASSWORD"])
        self.addCleanup(client.http.close)
        track = self.expected[1]["spotify_id"]
        result = benchmark.measure(client, track, warmups=1, runs=2)
        volume, daily, samples, plans = result
        self.assertEqual(volume["raw_rows"], 148)
        self.assertEqual(daily, [{"snapshot_date": "2025-02-17", "markets": 1,
                                  "top10_markets": 1, "best_rank": 7}])
        self.assertEqual(len(samples), 2 * len(benchmark.CASES))
        self.assertEqual({row["run"] for row in samples}, {1, 2})
        self.assertFalse(any(row["query_id"].startswith("warmup-") for row in samples))
        for case in benchmark.CASES:
            self.assertIn(f"=== {case} ", plans)
        with tempfile.TemporaryDirectory() as temp:
            out = Path(temp) / "report"
            benchmark.save(out, track, 1, 2, *result)
            with (out / "runs.csv").open(encoding="utf-8-sig") as file:
                self.assertEqual(len(list(csv.DictReader(file))), len(samples))
        # У первого трека нет известной страны. Пустой результат нельзя принять за успех.
        with self.assertRaisesRegex(RuntimeError, "не вернул строк"):
            benchmark.measure(client, self.expected[0]["spotify_id"], warmups=0, runs=1)

    def test_analytics(self):
        airflow_api.wait_for_batch(len(self.events))
        folder = benchmark.ROOT / "sql" / "analytics"
        for path in sorted(folder.glob("*.sql")):
            with self.subTest(query=path.name):
                rows = self.client.query(path.read_text(encoding="utf-8")).row_count
                self.assertEqual(rows, {"01-track-history.sql": 0, "02-top-tracks.sql": 10,
                                        "03-market-month.sql": 1}[path.name])

    def test_column_types(self):
        # Связанные слои должны одинаково понимать адрес сообщения и ключи витрин.
        airflow_api.wait_for_batch(len(self.events))
        query = (benchmark.ROOT / "sql/checks/80-types.sql").read_text(encoding="utf-8")
        schema = {}
        for db, table, column, kind in self.client.query(query).result_rows:
            schema.setdefault(f"{db}.{table}", {})[column] = kind
        for table in ("spotify_queue", "spotify_raw", "spotify_errors"):
            for name in self.expected[0]:
                self.assertEqual(schema[f"staging.{table}"][name], "Nullable(String)")
        clean = schema["storage.spotify_clean"]
        for name, kind in {
            "spotify_id": "FixedString(22)", "daily_rank": "UInt8", "popularity": "UInt8",
            "daily_movement": "Int8", "weekly_movement": "Int8", "key": "Int8",
            "time_signature": "UInt8", "mode": "UInt8", "duration_ms": "UInt32",
            "_partition": "UInt8", "_offset": "UInt64",
        }.items():
            self.assertEqual(clean[name], kind, name)
        self.assertEqual(schema["data_marts.track_daily"]["spotify_id"], clean["spotify_id"])
        self.assertEqual(schema["data_marts.market_daily"]["market"], clean["market"])
        row = self.client.query((HERE / "typed.sql").read_text()).first_row
        self.assertEqual(row, (Decimal("0.00000345"), Decimal("0.00000001"), Decimal("-54.341"),
                               Decimal("236.089"), -49, 49, 939666, -1))
