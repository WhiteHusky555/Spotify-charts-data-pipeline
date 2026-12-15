"""Initialise Airflow metadata after 'airflow db migrate'."""

import json
import os

from airflow.models import Connection
from airflow.utils.session import create_session
from airflow.www.app import cached_app
from confluent_kafka.admin import AdminClient


def create_admin(password):
    security = cached_app().appbuilder.sm
    if not security.find_user(username="spotify"):
        user = security.add_user(
            "spotify", "Spotify", "Charts", "spotify@localhost",
            security.find_role("Admin"), password,
        )
        if not user:
            raise RuntimeError("Airflow administrator creation failed")


def configure_connections(password):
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
            host="clickhouse", port=8123, login="spotify", password=password,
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

    client = Connection.get_connection_from_secrets('spotify_clickhouse').get_hook().get_client()
    try:
        if not client.ping():
            raise RuntimeError("ClickHouse is unavailable")
    finally:
        client.close()

    broker = AdminClient({"bootstrap.servers": kafka["bootstrap.servers"]})
    topic = broker.list_topics(timeout=10).topics.get("spotify_stream")
    if topic is None or topic.error or len(topic.partitions) != 3:
        raise RuntimeError("Expected three partitions in spotify_stream")


if __name__ == "__main__":
    secret = os.environ["LAB_PASSWORD"]
    create_admin(secret)
    configure_connections(secret)
    print("Airflow connections verified")
