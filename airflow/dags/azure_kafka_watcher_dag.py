from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.decorators import task
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.models.dagrun import DagRun
from airflow.utils.state import DagRunState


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
        max_messages=10000,
        max_batch_size=1000,
        poll_timeout=10.0,
    )

    # пропускаем запуск ETL, если в RAW нет новых записей
    @task.branch(retries=1, retry_delay=timedelta(seconds=15))
    def check_new_raw_data():
        hook = ClickHouseHook(clickhouse_conn_id="clickhouse_default")
        new_data = hook.get_first("""
            SELECT 1
            FROM staging.azure_raw
            WHERE record_inserted_at > greatest(
                (SELECT max(raw_record_inserted_at) FROM storage.azure_clean),
                (SELECT max(raw_record_inserted_at) FROM staging.azure_errors)
            )
            LIMIT 1
        """)
        if new_data and not DagRun.find(dag_id="azure_incremental_etl_dag", state=DagRunState.QUEUED):
            return "trigger_incremental_etl_dag"
        return None

        # запускаем ETL без ожидания завершения
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="azure_incremental_etl_dag",
        wait_for_completion=False,
    )

    wait_for_kafka_stream >> consume_microbatch >> check_new_raw_data() >> trigger_etl_dag