from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.common.sql.sensors.sql import SqlSensor


with DAG(
    dag_id="azure_kafka_watcher_dag",
    start_date=datetime(2026, 10, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["kafka", "azure", "lab8"],
) as dag:

    # ждём появления сообщения в Kafka через Triggerer
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id="kafka_default",
        topics=["azure_stream"],
        apply_function="azure_kafka_callbacks.any_message_exists",
        commit_offset=False,
        poll_interval=5,
        poll_timeout=1.0,
    )

    # вычитываем пачку сообщений и фиксируем offset группы Airflow
    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id="kafka_default",
        topics=["azure_stream"],
        apply_function="azure_kafka_callbacks.ignore_message",
        commit_cadence="end_of_operator",
        max_messages=500000,
        max_batch_size=1000,
        poll_timeout=10.0,
    )

    # проверяем наличие необработанных данных в RAW
    check_new_raw_data = SqlSensor(
        task_id="check_new_raw_data",
        conn_id="clickhouse_default",
        sql="""
            SELECT 1
            FROM staging.azure_raw
            WHERE record_inserted_at > '{{ var.value.get("azure_last_raw_time", "1970-01-01 03:00:00.000") }}'
            LIMIT 1
        """,
        mode="reschedule",
        poke_interval=10,
        timeout=15,
        soft_fail=True,
        retries=1,
        retry_delay=timedelta(seconds=15),
    )
    
    # запускаем ETL и асинхронно ждём его завершения
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="azure_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_kafka_stream >> consume_microbatch >> check_new_raw_data >> trigger_etl_dag
