"""Готовит Airflow к первому входу и работе с данными Spotify.

Создаёт администратора, настраивает подключения к ClickHouse и Kafka.
Если ClickHouse недоступен или у топика нет трёх партиций, запуск прерывается.
"""

import json
import os

from airflow.models import Connection, DagBag
from airflow.utils.session import create_session
from airflow.www.app import cached_app
from confluent_kafka.admin import AdminClient


def create_admin(username, password):
    # При повторном запуске сохраняет существующую учётную запись администратора.
    security = cached_app().appbuilder.sm
    if not security.find_user(username=username):
        user = security.add_user(
            username, "Spotify", "Charts", f"{username}@localhost",
            security.find_role("Admin"), password,
        )
        if not user:
            raise RuntimeError("Airflow administrator creation failed")


def configure_connections(username, password):
    # Создаёт или обновляет подключения, которые будут использовать задачи Airflow.
    kafka = {
        "bootstrap.servers": "kafka:9092",
        "group.id": "airflow_kafka_watcher_group",
        "security.protocol": "PLAINTEXT",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    connections = [
        Connection(
            conn_id="spotify_clickhouse", conn_type="clickhouse",
            host="clickhouse", port=8123, login=username, password=password,
        ),
        Connection(conn_id="kafka_default", conn_type="kafka", extra=json.dumps(kafka)),
    ]
    with create_session() as session:
        for connection in connections:
            existing = session.query(Connection).filter_by(conn_id=connection.conn_id).one_or_none()
            if existing is None:
                session.add(connection)
            else:
                connection.id = existing.id
                session.merge(connection)

    # Проверяет, что Airflow может подключиться к ClickHouse с сохранёнными настройками.
    client = Connection.get_connection_from_secrets('spotify_clickhouse').get_hook().get_client()
    try:
        if not client.ping():
            raise RuntimeError("ClickHouse is unavailable")
    finally:
        client.close()

    # Проверяет наличие топика и число партиций, по которым генератор распределяет данные.
    broker = AdminClient({"bootstrap.servers": kafka["bootstrap.servers"]})
    topic = broker.list_topics(timeout=10).topics.get("spotify_stream")
    if topic is None or topic.error or len(topic.partitions) != 3:
        raise RuntimeError("Expected three partitions in spotify_stream")


def verify_dags():
    # Останавливает запуск, если Airflow не смог прочитать один из двух DAG проекта.
    bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
    required = {"spotify_kafka_watcher_dag", "spotify_incremental_etl_dag"}
    missing = required.difference(bag.dags)
    if missing or bag.import_errors:
        raise RuntimeError(f"Недоступны DAG {sorted(missing)}, ошибки в {sorted(bag.import_errors)}")


if __name__ == "__main__":
    verify_dags()
    username = os.environ["LAB_USER"]
    secret = os.environ["LAB_PASSWORD"]
    create_admin(username, secret)
    configure_connections(username, secret)
    print("Airflow connections verified")
