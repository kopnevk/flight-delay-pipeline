import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "flights_stream"


def check_kafka_message(message):
    if message.value():
        logging.info(
            f"Получен сигнал из Kafka: partition={message.partition()}, offset={message.offset()}"
        )
        return True
    return False


def process_consumed_batch(message):
    raw_val = (message.value() or b"").decode("utf-8", errors="replace")
    logging.info(
        f"[Consumed] partition={message.partition()} offset={message.offset()} "
        f"| payload_preview={raw_val[:120]}"
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="flights_kafka_watcher_dag",
    default_args=default_args,
    schedule_interval="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["final_project", "kafka", "deferrable", "flights"],
) as dag:

    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="flights_kafka_watcher_dag.check_kafka_message",
        poll_timeout=5,
        poll_interval=10,
        commit_offset=False,
    )


    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="flights_kafka_watcher_dag.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=None,
        max_batch_size=50000,
        poll_timeout=10
    )


    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="flights_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_kafka_stream >> consume_microbatch >> trigger_etl_dag
