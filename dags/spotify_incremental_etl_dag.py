"""Разделяет новые сообщения Spotify на чистые записи и карантин, затем сверяет результат."""

import logging
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.python import PythonSensor

from spotify_callbacks import DEFAULT_ARGS


CONNECTION = "spotify_clickhouse"
CHECKPOINT = "spotify_last_verified_ms"
SQL = Path(__file__).resolve().parents[1] / "sql" / "etl"


def client():
    return closing(BaseHook.get_connection(CONNECTION).get_hook().get_client())


def query(name):
    return (SQL / name).read_text(encoding="utf-8")


def raw_ready(dag_run):
    # При ручном и плановом запусках обрабатываем всё, что уже есть в raw.
    coordinates = (dag_run.conf or {}).get("coordinates", [])
    if not isinstance(coordinates, list) or len(coordinates) > 100:
        raise ValueError("Ожидался список из не более чем 100 адресов Kafka")
    if not coordinates:
        return True

    keys = set()
    for pair in coordinates:
        if (not isinstance(pair, list) or len(pair) != 2 or
                any(type(n) is not int for n in pair) or
                not 0 <= pair[0] < 3 or not 0 <= pair[1] < 2**63):
            raise ValueError("Некорректная партиция или смещение Kafka")
        keys.add(f"{pair[0]}:{pair[1]}")
    with client() as db:
        seen = db.query(query("ready.sql"), parameters={"keys": sorted(keys)}).first_row[0]
    logging.info("В raw уже есть %d из %d сообщений контрольной порции", seen, len(keys))
    return seen == len(keys)


def balance(db, bounds):
    return db.query(query("balance.sql"), parameters=bounds).first_item


@task
def prepare_window(upper):
    # Перечитываем последнюю миллисекунду, чтобы не потерять записи с одинаковой меткой.
    previous = int(Variable.get(CHECKPOINT, default_var="0"))
    end_ms = int(upper[0][0])
    bounds = {"start_ms": previous - 1, "end_ms": end_ms}
    with client() as db:
        before = balance(db, bounds)
    logging.info("Окно в мс %s, до загрузки %s", bounds, before)
    return {"bounds": bounds, "before": before}


@task
def load(window, branch):
    # Считаем прирост с начала запуска. Повтор задачи после успешной вставки даст тот же XCom.
    filename, column = {"valid": ("valid.sql", "clean_rows"),
                        "error": ("error.sql", "error_rows")}[branch]
    bounds = window["bounds"]
    with client() as db:
        db.command(query(filename), parameters=bounds)
        after = balance(db, bounds)
    return after[column] - window["before"][column]


@task_group(group_id="load_group")
def load_group(ready):
    # Граница окна передаётся обеим веткам через XCom. Ветки выполняются независимо.
    upper = SQLExecuteQueryOperator(
        task_id="get_max_raw_inserted_at",
        conn_id=CONNECTION,
        sql="upper.sql",
        do_xcom_push=True,
    )
    ready >> upper
    window = prepare_window(upper.output)
    return {
        "window": window,
        "inserted_rows": load.override(task_id="load_valid_data")(window, "valid"),
        "inserted_errors": load.override(task_id="load_error_data")(window, "error"),
    }


@task
def check_results(window, inserted_rows, inserted_errors):
    # Подтверждаем окно только после проверки каждой координаты и двух счётчиков XCom.
    bounds, before = window["bounds"], window["before"]
    with client() as db:
        after = balance(db, bounds)
    if (after["missing"] or after["events"] != after["clean_rows"] + after["error_rows"]
            or inserted_rows != after["clean_rows"] - before["clean_rows"]
            or inserted_errors != after["error_rows"] - before["error_rows"]):
        raise ValueError(f"Нарушен баланс окна {bounds}, до загрузки {before}, после {after}")
    if bounds["end_ms"] > int(Variable.get(CHECKPOINT, default_var="0")):
        Variable.set(CHECKPOINT, str(bounds["end_ms"]))
    return {"inserted_rows": inserted_rows, "inserted_errors": inserted_errors}


@task
def notify(result):
    logging.info("Баланс подтверждён. Новых чистых записей %d, в карантине %d",
                 result["inserted_rows"], result["inserted_errors"])


with DAG(
    dag_id="spotify_incremental_etl_dag",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="*/15 * * * *",
    max_active_runs=1,
    catchup=False,
    is_paused_upon_creation=False,
    default_args=DEFAULT_ARGS,
    template_searchpath=[str(SQL)],
    tags=["spotify", "etl"],
) as dag:
    # По сигналу Kafka ждём именно полученные адреса. Расписание подбирает запоздалые записи.
    wait = PythonSensor(
        task_id="wait_for_raw",
        python_callable=raw_ready,
        mode="reschedule",
        poke_interval=5,
        timeout=120,
    )
    loaded = load_group(wait)
    notify(check_results(**loaded))
