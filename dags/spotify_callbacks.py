"""Общие настройки задач и обработчики событий Spotify для Airflow."""

import logging
from datetime import timedelta


def alert(context):
    # При окончательном сбое указывает, какую задачу и запуск открыть в Airflow.
    task = context["ti"]
    logging.error("[ALERT] DAG=%s run=%s task=%s try=%s",
                  task.dag_id, task.run_id, task.task_id, task.try_number)


WATCHER_DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
    "sla": timedelta(minutes=10),
    "on_failure_callback": alert,
}


ETL_DEFAULT_ARGS = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "sla": timedelta(minutes=15),
    "on_failure_callback": alert,
}


def signal(message):
    # Любое сообщение будит сенсор. Битый JSON тоже должен попасть в карантин.
    return [message.partition(), message.offset()]


def consume(message):
    # Передаёт только адрес сообщения. Полный текст уже читает ClickHouse в своей группе.
    coordinate = signal(message)
    logging.info("Kafka %s, partition=%s, offset=%s", message.topic(), *coordinate)
    return coordinate
