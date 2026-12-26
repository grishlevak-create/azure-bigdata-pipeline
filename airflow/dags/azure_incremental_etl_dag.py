import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

CLICKHOUSE_CONN_ID = "clickhouse_default"

FIELDS = "datetime, machineID, volt, rotate, pressure, vibration, model, age, comp, failure, label"


def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Задача {ti.task_id} в DAG {ti.dag_id} окончательно упала "
        f"(run_id={context['run_id']})."
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}


def load_data(table, view, columns, batch, rows_before):
    first, end, raw_count, clean_count, error_count = batch
    if raw_count == clean_count + error_count:
        return 0

    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)

    # время последней загруженной записи
    last_time = hook.get_first(f"""
        SELECT toString(max(raw_record_inserted_at)) FROM {table}
    """)[0]

    if last_time < end:
        hook.run(f"""
            INSERT INTO {table} ({columns})
            SELECT {columns}
            FROM {view}(inserted_at_start = '{last_time}', inserted_at_end = '{end}')
        """)

    rows_after = hook.get_first(f"""
        SELECT count() FROM {table}
        WHERE raw_record_inserted_at BETWEEN '{first}' AND '{end}'
    """)[0]
    inserted = rows_after - rows_before
    logging.info(f"В {table} вставлено строк: {inserted}")
    return inserted


with DAG(
    dag_id="azure_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "azure", "lab8"],
) as dag:

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT 1
            FROM staging.azure_raw
            WHERE record_inserted_at > greatest(
                (SELECT max(raw_record_inserted_at) FROM storage.azure_clean),
                (SELECT max(raw_record_inserted_at) FROM staging.azure_errors)
            )
            LIMIT 1
        """,
        mode="reschedule",
        poke_interval=10,
        timeout=30,
        soft_fail=True,
    )

    # обе ветки получают одни и те же границы пачки через XCom
    @task_group(group_id="load_group")
    def load_group():
        # уже загруженные строки
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                WITH
                    least(
                        (SELECT max(raw_record_inserted_at) FROM storage.azure_clean),
                        (SELECT max(raw_record_inserted_at) FROM staging.azure_errors)
                    ) AS checked_until,
                    (SELECT minOrNull(record_inserted_at) FROM staging.azure_raw
                     WHERE record_inserted_at > checked_until) AS first_at,
                    (SELECT max(record_inserted_at) FROM staging.azure_raw) AS end_at
                SELECT
                    toString(first_at), toString(end_at),
                    (SELECT count() FROM staging.azure_raw
                     WHERE record_inserted_at BETWEEN first_at AND end_at) AS raw_count,
                    (SELECT count() FROM storage.azure_clean
                     WHERE raw_record_inserted_at BETWEEN first_at AND end_at) AS valid_before,
                    (SELECT count() FROM staging.azure_errors
                     WHERE raw_record_inserted_at BETWEEN first_at AND end_at) AS errors_before
            """,
            do_xcom_push=True,
        )

        @task
        def load_valid_data(batch) -> int:
            _, _, _, valid_before, _ = batch[0]
            columns = FIELDS + ", raw_record_inserted_at"
            return load_data("storage.azure_clean", "staging.azure_valid_view",
                             columns, batch[0], valid_before)

        @task
        def load_error_data(batch) -> int:
            _, _, _, _, errors_before = batch[0]
            columns = FIELDS + """, _message_timestamp, _topic, _partition, _offset,
                _error, _raw_message, raw_record_inserted_at, error_reason"""
            return load_data("staging.azure_errors", "staging.azure_errors_view",
                             columns, batch[0], errors_before)

        batch = get_max_raw_inserted_at.output
        return load_valid_data(batch), load_error_data(batch), batch

    @task
    def check_results(valid_rows, error_rows, batch) -> dict:
        _, _, raw_count, valid_before, errors_before = batch[0]
        expected = raw_count - valid_before - errors_before
        total = valid_rows + error_rows
        logging.info(f"Новых строк RAW = {expected}, CLEAN + ERRORS = {total}")
        if expected != total:
            raise ValueError(f"Нарушен баланс строк: {expected} != {total}")

        return {"inserted_rows": valid_rows, "inserted_errors": error_rows}

    @task
    def notify(summary):
        logging.info(f"Загрузка завершена: {summary}")

    valid, errors, batch = load_group()
    wait_for_new_raw_data >> batch
    summary = check_results(valid, errors, batch)
    notify(summary)
