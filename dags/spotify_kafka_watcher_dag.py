"""Ждёт сообщения Spotify, читает контрольную порцию и запускает обработку в ClickHouse."""

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor

from spotify_callbacks import WATCHER_DEFAULT_ARGS


TOPIC = "spotify_stream"
KAFKA = "kafka_default"

with DAG(
    dag_id="spotify_kafka_watcher_dag",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    is_paused_upon_creation=False,
    default_args=WATCHER_DEFAULT_ARGS,
    render_template_as_native_obj=True,
    tags=["spotify", "kafka"],
) as dag:
    # В провайдере 3.1.0 сенсор сам вызывает defer(). Смещение оставляем для следующей задачи.
    wait = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA,
        topics=[TOPIC],
        apply_function="spotify_callbacks.signal",
        commit_offset=False,
        poll_timeout=2,
    )

    # Группа Airflow подтверждает чтение после обработки всей контрольной порции.
    batch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA,
        topics=[TOPIC],
        apply_function="spotify_callbacks.consume",
        return_apply_function_results=True,
        commit_cadence="end_of_operator",
        max_messages=100,
        max_batch_size=100,
        poll_timeout=5,
    )

    # ETL проверит, что ClickHouse уже получил эти сообщения. Пока он работает, воркер свободен.
    trigger = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="spotify_incremental_etl_dag",
        conf={"coordinates": "{{ ti.xcom_pull(task_ids='consume_microbatch') or "
                             "[ti.xcom_pull(task_ids='wait_for_kafka_stream')] }}"},
        wait_for_completion=True,
        deferrable=True,
        poke_interval=3,
    )

    wait >> batch >> trigger
