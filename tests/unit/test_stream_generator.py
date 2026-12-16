"""Проверяет генератор на небольшом временном CSV без подключения к Kafka.

Тесты не меняют рабочий файл, данные стенда и сохранённую позицию чтения.
"""

import csv
import fcntl
import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts import stream_generator as gen


class GeneratorTests(unittest.TestCase):
    def setUp(self):
        # Готовит пример с запятыми, кавычками и переносами строк в названиях треков.
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.path = self.root / "sample.csv"
        with self.path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["name"] + [key for key, _ in gen.FAULTS])
            for i in range(1, 142):
                writer.writerow([f'Трек "{i}",\nчасть 2'] + ["original"] * len(gen.FAULTS))
        digest = hashlib.sha256(self.path.read_bytes()).hexdigest()
        (self.root / "dataset.sha256").write_text(digest)
        self.enterContext(patch.object(gen, "STATE", self.root))
        self.enterContext(patch.object(gen, "SCRIPTS", self.root))
        self.producer = self.enterContext(patch.object(gen, "Producer")).return_value
        self.producer.flush.return_value = 0

    def send(self, count=100, inject=True, broken=False):
        # Запускает генератор с тестовым CSV и записывает отправленные сообщения для сверки.
        with self.path.open("rb") as source, redirect_stdout(io.StringIO()):
            gen.generate(source, count, inject, broken)

    def test_batch_boundaries_and_continuation(self):
        # Проверяет продолжение с нужной строки, оба вида брака и порядок партиций.
        previous = 0
        for end, expected in [(1, 1), (10, 11), (25, 28), (50, 57), (100, 114)]:
            self.send(end - previous)
            previous = end
            self.assertEqual(self.producer.produce.call_count, expected)
        self.send(30)
        events = iter(self.producer.produce.call_args_list)
        for i in range(1, 131):
            original = json.loads(next(events).kwargs["value"])
            self.assertEqual(original["name"], f'Трек "{i}",\nчасть 2')
            if i % 10 == 0:
                field, value = gen.FAULTS[i // 10 - 1]
                self.assertEqual(original[field], "original")
                self.assertEqual(json.loads(next(events).kwargs["value"]), {**original, field: value})
            if i % 25 == 0:
                with self.assertRaises(json.JSONDecodeError):
                    json.loads(next(events).kwargs["value"])
        self.assertIsNone(next(events, None))
        for index, call in enumerate(self.producer.produce.call_args_list):
            self.assertEqual(call.kwargs["partition"], index % 3)

    def test_standalone_error_source_only_and_eof(self):
        # Проверяет отдельный битый JSON, отправку оригиналов и остановку в конце файла.
        self.send(broken=True)
        self.send(200, inject=False)
        self.send()
        calls = self.producer.produce.call_args_list
        self.assertEqual(len(calls), 142)
        self.assertEqual(json.loads(calls[1].kwargs["value"])["name"], 'Трек "1",\nчасть 2')
        self.assertEqual(json.loads(calls[-1].kwargs["value"])["name"], 'Трек "141",\nчасть 2')

    def test_unconfirmed_batch_keeps_previous_position(self):
        # Проверяет, что при ошибке доставки следующая попытка начнётся с той же записи.
        self.send(9)
        state = self.root / "position.json"
        previous = state.read_bytes()
        self.producer.flush.return_value = 1
        with self.assertRaises(RuntimeError):
            self.send(1)
        self.assertEqual(state.read_bytes(), previous)
        self.producer.flush.return_value = 0
        self.producer.produce.side_effect = lambda *a, **kw: kw["on_delivery"]("failure", None)
        with self.assertRaises(RuntimeError):
            self.send(1)
        self.assertEqual(state.read_bytes(), previous)

    def test_corrupt_position_and_changed_source(self):
        # Проверяет отказ от отправки при повреждённой позиции или изменённом CSV.
        (self.root / "position.json").write_text("{}")
        with self.assertRaises(ValueError):
            self.send()
        self.path.write_bytes(b"edited")
        with self.assertRaisesRegex(ValueError, "CSV"):
            self.send()
        self.producer.produce.assert_not_called()

    def test_injections_do_not_depend_on_batch_size(self):
        # Одна отправка и несколько небольших должны дать один и тот же поток.
        self.send(130)
        expected = self.producer.produce.call_args_list
        (self.root / "position.json").unlink()
        self.producer.reset_mock()
        for size in (9, 1, 15, 24, 2, 79):
            self.send(size)

        def messages(calls):
            return [(c.args[0], c.kwargs["partition"], c.kwargs["value"]) for c in calls]

        self.assertEqual(messages(expected), messages(self.producer.produce.call_args_list))

    def test_wrong_column_count_is_rejected_before_delivery(self):
        # Неполная строка не должна сдвинуть позицию всей порции.
        self.path.write_bytes(b"name,artists\none,singer\ntwo\n")
        digest = hashlib.sha256(self.path.read_bytes()).hexdigest()
        (self.root / "dataset.sha256").write_text(digest)
        with self.assertRaisesRegex(ValueError, "2"):
            self.send()
        self.producer.produce.assert_not_called()
        self.assertFalse((self.root / "position.json").exists())

    def test_rejects_incompatible_position(self):
        # Запрещает продолжение с позиции чужого файла или за концом CSV.
        self.send(10)
        state = self.root / "position.json"
        saved = json.loads(state.read_text())
        self.producer.reset_mock()
        for change in ({"sha256": "other"}, {"offset": self.path.stat().st_size + 1},
                       {"rows": -1}, {"messages": 9}, {"offset": True}):
            with self.subTest(change=change):
                state.write_text(json.dumps({**saved, **change}))
                with self.assertRaises(ValueError):
                    self.send()
        self.producer.produce.assert_not_called()

    def test_invalid_cli_options(self):
        # Ошибочные параметры отклоняются до чтения CSV и отправки в Kafka.
        for args in (["--count", "0"], ["--count", "-1"], ["--count", "x"],
                     ["--broken", "--count", "1"], ["--broken", "--no-errors"]):
            with self.subTest(args=args), patch("sys.argv", ["generator", *args]):
                with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc:
                    gen.main()
                self.assertEqual(exc.exception.code, 2)
        self.producer.produce.assert_not_called()

    def test_concurrent_run_is_rejected(self):
        # Если другая копия уже читает CSV, вторая завершается до отправки.
        with (self.root / "lock").open("a") as lock, patch("sys.argv", ["generator"]):
            fcntl.flock(lock, fcntl.LOCK_EX)
            with self.assertRaisesRegex(RuntimeError, "Уже запущен"):
                gen.main()
        self.producer.produce.assert_not_called()


if __name__ == "__main__":
    unittest.main()
