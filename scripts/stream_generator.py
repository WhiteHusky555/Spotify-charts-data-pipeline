"""Отправляет в Kafka следующую порцию чартов Spotify из CSV.

По умолчанию берёт 100 исходных записей и дополнительно отправляет 10 копий
с ошибками в полях и 4 битых JSON. В конце файла берёт оставшиеся записи.
Следующий запуск продолжает с сохранённой позиции.
"""

import argparse
import csv
import fcntl
import hashlib
import json
import os
import sys
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path

from confluent_kafka import KafkaException, Producer


SCRIPTS = Path(__file__).parent
CSV = SCRIPTS.parent / "data/Top_spotify_songs.csv"
STATE = Path("/opt/airflow/generator_state")
TOPIC = "spotify_stream"
PARTITIONS = 3
BATCH_SIZE = 100

# В каждой дополнительной копии меняется одно поле. После 13 примеров цикл повторяется.
# Причины отклонения этих записей перечислены в sql/ddl/03-quality.sql.
FAULTS = (
    ("duration_ms", "-1"),
    ("snapshot_date", "2025-02-31"),
    ("spotify_id", "bad-id"),
    ("artists", ""),
    ("country", "ZZ"),
    ("daily_rank", "51"),
    ("popularity", "101"),
    ("daily_movement", "-50"),
    ("is_explicit", "unknown"),
    ("danceability", "1.5"),
    ("key", "12"),
    ("tempo", "-1"),
    ("album_release_date", "not-a-date"),
)


@dataclass
class Position:
    # Хранит версию CSV и прогресс отправки между запусками.
    sha256: str
    offset: int  # Позиция в байтах сразу после последней записи CSV.
    rows: int = 0
    messages: int = 0  # Учитывает добавки для продолжения обхода партиций.


def load_position(path, digest, start, size):
    # Определяет, с какой записи продолжить чтение. При первом запуске пропускает заголовок.
    if not path.exists():
        return Position(digest, start)
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or set(data) != {"sha256", "offset", "rows", "messages"}:
        raise ValueError("Повреждён файл позиции генератора")
    pos = Position(**data)
    if pos.sha256 != digest:
        raise ValueError("Сохранённая позиция относится к другой версии CSV")
    if (any(type(n) is not int for n in (pos.offset, pos.rows, pos.messages))
            or not start <= pos.offset <= size or not 0 <= pos.rows <= pos.messages
            or (pos.rows == 0) != (pos.offset == start)):
        raise ValueError("Некорректная позиция генератора")
    return pos


def save_position(path, pos):
    # Сохраняет место для следующего запуска после подтверждения всей порции в Kafka.
    temp = path.with_suffix(".tmp")
    with temp.open("w") as file:
        json.dump(asdict(pos), file)
        file.flush()
        os.fsync(file.fileno())
    temp.replace(path)


def read_batch(source, fields, start, count, inject):
    # Готовит сообщения из CSV. Каждая исходная запись отправится без изменений.
    # Название с переносом строки по-прежнему считается частью одной записи.
    lines = (line.decode("utf-8") for line in iter(source.readline, b""))
    reader = csv.reader(lines, strict=True)
    batch = []
    for number in range(start + 1, start + count + 1):
        values = next(reader, None)
        if values is None:
            break
        if len(values) != len(fields):
            raise ValueError(f"В записи {number} неверное число колонок")
        row = dict(zip(fields, values))
        batch.append(("source", json.dumps(row, ensure_ascii=False)))
        # К каждой десятой записи добавляем копию с бизнес-ошибкой.
        if inject and number % 10 == 0:
            field, value = FAULTS[(number // 10 - 1) % len(FAULTS)]
            dirty = {**row, field: value}
            batch.append((field, json.dumps(dirty, ensure_ascii=False)))
        # К каждой 25-й добавляем битый JSON. Для 50-й и 100-й сработают оба правила.
        if inject and number % 25 == 0:
            batch.append(("broken", f'{{"spotify_id":!{number}}}'))
    return batch


def publish(producer, batch, sent):
    # Распределяет все сообщения по трём партициям и ждёт подтверждения доставки.
    errors = []

    def delivered(error, _message):
        if error is not None:
            errors.append(str(error))

    for index, (_, payload) in enumerate(batch, start=sent):
        producer.produce(TOPIC, value=payload.encode("utf-8"),
                         partition=index % PARTITIONS, on_delivery=delivered)

    # Если брокер не подтвердил всю порцию, оставляем прежнюю позицию чтения.
    remaining = producer.flush(35)
    if errors or remaining:
        reason = errors[0] if errors else f"нет подтверждения для {remaining} сообщений"
        raise RuntimeError(f"Kafka: {reason}. Позиция этой порции не сохранена")


def generate(source, count, inject, broken):
    # Проверяет исходный файл, отправляет запрошенное число записей и выводит итоговые счётчики.
    digest = hashlib.file_digest(source, "sha256").hexdigest()
    if digest != (SCRIPTS / "dataset.sha256").read_text().strip():
        raise ValueError("Контрольная сумма CSV не совпала. Проверьте файл в data/")
    source.seek(0)
    fields = next(csv.reader([source.readline().decode("utf-8-sig")]))
    path = STATE / "position.json"
    size = os.fstat(source.fileno()).st_size
    pos = load_position(path, digest, source.tell(), size)
    source.seek(pos.offset)
    if not broken and pos.offset == size:
        print(f"CSV закончился. Прочитано {pos.rows} записей, новых сообщений нет.")
        return

    producer = Producer({
        "bootstrap.servers": "kafka:9092",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    })
    first = pos.rows
    before = pos.messages
    counts = Counter()
    while pos.rows - first < count:
        if broken:
            # Отдельная демонстрация ошибки разбора JSON не расходует записи CSV.
            batch = [("broken", '{"spotify_id":!}')]
        else:
            limit = min(BATCH_SIZE, count - (pos.rows - first))
            batch = read_batch(source, fields, pos.rows, limit, inject)
        if not batch:
            break
        publish(producer, batch, pos.messages)
        counts.update(kind for kind, _ in batch)
        pos.rows = first + counts["source"]
        pos.messages += len(batch)
        pos.offset = source.tell()
        save_position(path, pos)
        if broken or pos.offset == size:
            break

    if pos.rows > first:
        print(f"CSV: записи {first + 1}–{pos.rows}")
    dirty = {field: counts[field] for field, _ in FAULTS if counts[field]}
    print(f"Исходных: {counts['source']}, копий с браком: {sum(dirty.values())}, "
          f"битых JSON: {counts['broken']}")
    if dirty:
        print("Подмены: " + ", ".join(f"{key} × {n}" for key, n in dirty.items()))
    print(f"Kafka подтвердила: {pos.messages - before}. Всего отправлено: {pos.messages}")
    if pos.offset == size:
        print("Достигнут конец CSV.")


def main():
    # Проверяет параметры запуска и не даёт двум процессам отправить одну и ту же порцию.
    parser = argparse.ArgumentParser(description="Генератор сообщений Spotify")
    parser.add_argument("--count", type=int, help="Сколько записей взять из CSV (по умолчанию 100)")
    parser.add_argument("--no-errors", action="store_true", help="Отправить только исходные строки")
    parser.add_argument("--broken", action="store_true", help="Один битый JSON без продвижения по CSV")
    args = parser.parse_args()
    if args.count is not None and args.count < 1:
        parser.error("--count должен быть положительным")
    if args.broken and (args.count is not None or args.no_errors):
        parser.error("--broken используется отдельно")

    with (STATE / "lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Уже запущен другой генератор") from None
        with CSV.open("rb") as source:
            generate(source, args.count or BATCH_SIZE, not args.no_errors, args.broken)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, csv.Error, KafkaException) as exc:
        sys.exit(f"Ошибка генератора: {exc}")
