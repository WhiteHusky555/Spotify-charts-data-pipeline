"""Проверяет доставку тестовых чартов через настоящие Kafka и ClickHouse."""

import csv
import hashlib
import os
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import clickhouse_connect

from scripts import stream_generator as gen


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
            host="clickhouse", username="spotify", password=os.environ["LAB_PASSWORD"],
        )
        cls.addClassCleanup(cls.client.close)
        query = (HERE / "messages.sql").read_text()
        if cls.client.query(query).row_count:
            raise RuntimeError("Для теста нужна пустая таблица spotify_raw")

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
