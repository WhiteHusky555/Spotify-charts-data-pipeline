"""Ожидание запуска задач и чтение XCom из REST API тестового Airflow."""

import ast
import os
import time
from urllib.parse import quote

import requests


WATCHER = "spotify_kafka_watcher_dag"
ETL = "spotify_incremental_etl_dag"


def api(dag, suffix="", *, payload=None):
    response = requests.request(
        "GET" if payload is None else "POST",
        f"http://webserver:8080/api/v1/dags/{dag}/dagRuns{suffix}",
        auth=(os.environ["LAB_USER"], os.environ["LAB_PASSWORD"]),
        json=payload,
        timeout=10,
    )
    response.raise_for_status()
    return response.json()


def wait_for_sensor(exclude=None, timeout=180):
    # Следующий запуск @continuous начинается только после завершения связанного ETL.
    deadline = time.monotonic() + timeout
    state = "нет запусков"
    while time.monotonic() < deadline:
        # Сразу после старта API уже доступен, пока планировщик ещё импортирует DAG.
        try:
            runs = api(WATCHER, "?order_by=-execution_date&limit=1")["dag_runs"]
        except requests.HTTPError as error:
            if error.response.status_code != 404:
                raise
            time.sleep(2)
            continue
        if runs:
            run = runs[0]
            key = quote(run["dag_run_id"], safe="")
            if run["state"] == "failed":
                raise AssertionError(f"Ошибка watcher {key}")
            if key != exclude and run["state"] == "running":
                state = api(WATCHER, f"/{key}/taskInstances/wait_for_kafka_stream")["state"]
                if state == "deferred":
                    return key
        time.sleep(2)
    raise AssertionError(f"Сенсор не перешёл в deferred, последнее состояние {state}")


def wait_for_batch(size, timeout=180):
    # Собираем все контрольные порции. Расписание может успеть обработать данные раньше watcher.
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        runs = api(ETL, "?order_by=-execution_date&limit=50")["dag_runs"]
        if any(run["state"] == "failed" for run in runs):
            raise AssertionError("ETL завершился ошибкой")
        received = [pair for run in runs if run["state"] == "success"
                    for pair in run["conf"].get("coordinates", [])]
        if len(received) >= size:
            return runs, received
        time.sleep(2)
    raise AssertionError(f"ETL подтвердил {len(received)} из {size} адресов Kafka")


def result(run):
    # API Airflow 2.11 возвращает словарь XCom в виде строки.
    key = quote(run["dag_run_id"], safe="")

    def xcom(task):
        entry = api(ETL, f"/{key}/taskInstances/{task}/xcomEntries/return_value")
        return ast.literal_eval(entry["value"])

    totals = xcom("check_results")
    if totals != {"inserted_rows": xcom("load_group.load_valid_data"),
                  "inserted_errors": xcom("load_group.load_error_data")}:
        raise AssertionError(f"Счётчики XCom не совпали в {key}")
    return totals


def rerun():
    # Запускаем ETL вручную на уже обработанных данных.
    run = api(ETL, payload={"conf": {}})
    key = quote(run["dag_run_id"], safe="")
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        run = api(ETL, f"/{key}")
        if run["state"] == "success":
            return result(run)
        if run["state"] == "failed":
            raise AssertionError(f"Ошибка повторного запуска {key}")
        time.sleep(2)
    raise AssertionError(f"Повторный запуск {key} не завершился за 120 секунд")
