# ЛР 8. Запуск стенда Azure

```bash
git clone https://github.com/grishlevak-create/azure-bigdata-pipeline.git
cd azure-bigdata-pipeline
mkdir -p data airflow/logs airflow/plugins
curl -fL https://huggingface.co/datasets/odysseywt/Azure/resolve/main/Azure.csv -o data/Azure.csv
```

IP ВМ в примере — `192.168.56.116`. 
В [Compose ClickHouse](clickhouse/docker-compose-clickhouse.yaml#L15-L16) заменить `192.168.56.102` на IP ВМ для обоих портов. 
В [airflow.cfg](airflow/config/airflow.cfg) указать `base_url = http://192.168.56.116:8080`.

```bash
# Настройка прав Airflow
echo "AIRFLOW_UID=$(id -u)" > airflow/.env

# Сборка общего образа Airflow и запуск стенда
docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml build airflow-scheduler
docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d

# Создание топика после запуска Kafka
docker exec kafka-kraft-single /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic azure_stream --partitions 3 --replication-factor 1
```

**ClickHouse** — `192.168.56.116:8123`, `admin/admin`. После создания топика выполнить [DDL из lab8.sql](lab8.sql#L1-L407) (строки 1–407).

**[Airflow](http://192.168.56.116:8080)** — `airflow/airflow`. В Admin → Connections добавить два подключения.

- `clickhouse_default` (ClickHouse) — `clickhouse-single-node:8123`, база `default`, `admin/admin`.
- `kafka_default` (Apache Kafka) — поле Config Dict.

```json
# Параметры подключения Airflow к Kafka (Config Dict)
{"bootstrap.servers":"kafka:9092","group.id":"airflow_kafka_watcher_group","auto.offset.reset":"earliest","enable.auto.commit":false}
```

Включить `azure_incremental_etl_dag`, затем `azure_kafka_watcher_dag`.

Проверка — `python3 stream_generator.py 100 0`. [Баланс после ETL](lab8.sql#L650-L654) на пустом стенде — RAW 100, CLEAN 88, ERRORS 12, MART 88.
