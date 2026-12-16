"""Сравнивает охват трека на трёх слоях запущенного ClickHouse. Выполняет только чтение."""

import argparse
import csv
import json
import os
import re
import statistics
import time
import uuid
from datetime import datetime
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql" / "benchmark"
DEFAULT_TRACK = "2plbrEY59IikOBgBGLjaoe"  # Die With A Smile
DORA_TRACK = "2trqztH7oPUwOKMf8FqfvV"  # Aarne, Дора — Трезво

# Для clean отдельно проверяем эффект индекса, проекции и их сочетания.
CASES = {
    "raw": ("01-raw", {}),
    "clean_base": ("02-clean", {"use_skip_indexes": 0, "optimize_use_projections": 0}),
    "clean_index": ("02-clean", {"use_skip_indexes": 1, "optimize_use_projections": 0}),
    "clean_projection": ("02-clean", {"use_skip_indexes": 0, "optimize_use_projections": 1}),
    "clean_both": ("02-clean", {"use_skip_indexes": 1, "optimize_use_projections": 1}),
    "mart": ("03-mart", {}),
}


def sql(name):
    return (SQL / f"{name}.sql").read_text(encoding="utf-8").strip().rstrip(";")


class ClickHouse:
    """Читает ответы по HTTP. Пароль остаётся в заголовке, в URL его нет."""

    def __init__(self, host, user, password):
        self.http = HTTPConnection(host, 8123, timeout=60)
        self.headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": password.encode("utf-8")}

    def query(self, statement, **params):
        params.update(default_format="JSONEachRow", output_format_json_quote_64bit_integers=0,
                      wait_end_of_query=1, log_queries=1)
        url = "/?" + urlencode(params)
        body = statement.encode("utf-8")
        start = time.perf_counter_ns()
        self.http.request("POST", url, body, self.headers)
        response = self.http.getresponse()
        data = response.read()
        elapsed = (time.perf_counter_ns() - start) / 1_000_000
        if response.status != 200:
            if response.status in (401, 403):
                raise RuntimeError("Проверьте LAB_PASSWORD и доступ к system.query_log.")
            raise RuntimeError(data.decode("utf-8", "replace")[:600])
        return [json.loads(line) for line in data.splitlines()], round(elapsed, 3)


def collect_log(client, prefix, samples):
    # ClickHouse пишет системный журнал с задержкой. Ждём вне измеряемого интервала.
    deadline = time.monotonic() + 30
    while True:
        rows, _ = client.query(sql("log"), param_prefix=prefix)
        ids = {row["query_id"] for row in rows}
        if len(rows) == len(samples) and ids == samples.keys():
            return [{**samples[row["query_id"]], **row} for row in rows]
        if time.monotonic() >= deadline:
            raise RuntimeError(f"В system.query_log найдено {len(ids)} из {len(samples)} запросов. "
                               "Проверьте доступ к журналу и настройки log_queries.")
        time.sleep(1)


def measure(client, track, warmups, runs):
    """Проверяет равенство ответов и собирает метрики только зачётных кругов."""
    before = client.query(sql("volume"))[0][0]
    print("ClickHouse", before, flush=True)
    if not before["clean_rows"] or before["raw_rows"] != before["clean_rows"] + before["error_rows"]:
        raise RuntimeError("Нет данных или не сходится баланс. Дождитесь окончания ETL.")
    queries = {case: sql(name) for case, (name, _) in CASES.items()}
    plans = []
    for case, (_, settings) in CASES.items():
        plan, _ = client.query("EXPLAIN indexes = 1\n" + queries[case], param_track=track, **settings)
        plans.append(f"=== {case} {settings} ===\n" + "\n".join(row["explain"] for row in plan))

    prefix = f"spotify-{uuid.uuid4().hex}-"
    samples = {}
    reference = None
    cases = list(CASES)
    for i in range(-warmups, runs):
        # Меняем первый запрос каждого круга, чтобы один вариант не шёл всегда первым.
        shift = i % len(cases)
        for case in cases[shift:] + cases[:shift]:
            query_id = f"{prefix}{i+1:04d}-{case}"
            if i < 0:
                query_id = "warmup-" + query_id
            rows, elapsed = client.query(queries[case], query_id=query_id, param_track=track,
                                         **CASES[case][1])
            if not rows:
                raise RuntimeError(f"{case} не вернул строк. Выберите --track из загруженных чартов "
                                   "с известной страной и проверьте срок хранения raw.")
            if reference is None:
                reference = rows
            if rows != reference:
                raise RuntimeError(f"{case} дал другой результат. Проверьте ETL, дубли и TTL raw.")
            if i >= 0:
                samples[query_id] = {"run": i + 1, "case": case, "client_ms": elapsed}
        print(f"Прогрев {i+warmups+1}/{warmups}" if i < 0 else f"Замер {i+1}/{runs}", flush=True)

    if before != client.query(sql("volume"))[0][0]:
        raise RuntimeError("Объём данных изменился. Повторите замер после завершения загрузки.")
    return before, reference, collect_log(client, prefix, samples), "\n\n".join(plans)


def write_csv(path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def save(folder, track, warmups, runs, volume, daily, samples, plans):
    folder.mkdir(parents=True, exist_ok=False)
    write_csv(folder / "runs.csv", samples)
    write_csv(folder / "daily.csv", daily)
    (folder / "explain.txt").write_text(plans + "\n", encoding="utf-8")
    lines = [
        "# Сравнение запросов ClickHouse " + volume["server_version"],
        "", f"Трек `{track}`. Все варианты вернули одинаковые данные за {len(daily)} дн.",
        f"Raw — {volume['raw_rows']}, clean — {volume['clean_rows']}, ошибки — {volume['error_rows']}.",
        f"Прогревов на вариант — {warmups}, измерений — {runs}. Кэш запросов выключен, до 4 потоков.",
        "", "В таблице приведены медианы. В скобках указан диапазон времени сервера в мс.",
        "", "| Вариант | query_duration_ms (min…max) | client_ms | read_rows | read_bytes | selected_marks |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for case in CASES:
        group = [r for r in samples if r["case"] == case]
        times = [r["query_duration_ms"] for r in group]
        values = [statistics.median(r[k] for r in group)
                  for k in ("client_ms", "read_rows", "read_bytes", "selected_marks")]
        counts = " | ".join(f"{n:,}".removesuffix(".0").replace(",", " ") for n in values[1:])
        lines.append(f"| {case} | {statistics.median(times)} ({min(times)}…{max(times)}) "
                     f"| {values[0]:.3f} | {counts} |")
    text = "\n".join(lines) + "\n"
    (folder / "summary.md").write_text(text, encoding="utf-8")
    print(text, folder)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warmups", type=int, default=2, help="прогревов на вариант (2)")
    parser.add_argument("--runs", type=int, default=10, help="измерений на вариант (10)")
    parser.add_argument("--track", default=DEFAULT_TRACK, help="Spotify ID, по умолчанию Die With A Smile")
    args = parser.parse_args()
    if not 0 <= args.warmups <= 100 or not 1 <= args.runs <= 1000:
        parser.error("Нужно от 0 до 100 прогревов и от 1 до 1000 измерений.")
    if args.track.casefold() in {"dora", "дора"}:
        args.track = DORA_TRACK
        print("Дора в чарте. Кэш в отключке. На цифры смотрим трезво.")
        print("Aarne и Дора — «Трезво». В полном CSV трек попал в чарты четырёх стран за 14 дней.")
        print("Первая запись трека в исходном CSV — № 1 640 454.", flush=True)
    if not re.fullmatch(r"[a-zA-Z0-9]{22}", args.track):
        parser.error("Spotify ID должен состоять из 22 латинских букв и цифр.")
    # У учебной учётной записи по умолчанию пароль совпадает с логином.
    username = "admin"
    client = ClickHouse("127.0.0.1", username, os.getenv("LAB_PASSWORD") or username)
    folder = ROOT / "results" / "benchmark" / datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    try:
        result = measure(client, args.track, args.warmups, args.runs)
        save(folder, args.track, args.warmups, args.runs, *result)
    except (OSError, HTTPException, RuntimeError, ValueError) as exc:
        parser.exit(1, f"Ошибка замера на 127.0.0.1:8123. {exc}\n")
    finally:
        client.http.close()


if __name__ == "__main__":
    main()
