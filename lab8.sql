-- таблица для профилирования
CREATE TABLE IF NOT EXISTS default.azure_profile
(
    datetime Nullable(String),
    machineID Nullable(String),
    volt Nullable(String),
    rotate Nullable(String),
    pressure Nullable(String),
    vibration Nullable(String),
    model Nullable(String),
    age Nullable(String),
    comp Nullable(String),
    failure Nullable(String),
    label Nullable(String)
)
ENGINE = MergeTree
ORDER BY tuple();

-- Staging

CREATE DATABASE IF NOT EXISTS staging;

-- 1. таблица сырых данных
CREATE TABLE staging.azure_raw
(
    datetime Nullable(String),
    machineID Nullable(String),
    volt Nullable(String),
    rotate Nullable(String),
    pressure Nullable(String),
    vibration Nullable(String),
    model Nullable(String),
    age Nullable(String),
    comp Nullable(String),
    failure Nullable(String),
    label Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

-- 2. таблица Kafka
CREATE TABLE staging.azure_queue
(
    datetime Nullable(String),
    machineID Nullable(String),
    volt Nullable(String),
    rotate Nullable(String),
    pressure Nullable(String),
    vibration Nullable(String),
    model Nullable(String),
    age Nullable(String),
    comp Nullable(String),
    failure Nullable(String),
    label Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'azure_stream',
    kafka_group_name = 'clickhouse_azure_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream';

-- 3. materialized view Kafka → RAW
CREATE MATERIALIZED VIEW staging.mv_azure_kafka
TO staging.azure_raw
(
    datetime Nullable(String),
    machineID Nullable(String),
    volt Nullable(String),
    rotate Nullable(String),
    pressure Nullable(String),
    vibration Nullable(String),
    model Nullable(String),
    age Nullable(String),
    comp Nullable(String),
    failure Nullable(String),
    label Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
AS
SELECT
    datetime,
    machineID,
    volt,
    rotate,
    pressure,
    vibration,
    model,
    age,
    comp,
    failure,
    label,
    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    nullIf(_error, '') AS _error,
    _raw_message
FROM staging.azure_queue;

-- 4. карантин ошибочных записей
CREATE TABLE staging.azure_errors
(
    datetime Nullable(String),
    machineID Nullable(String),
    volt Nullable(String),
    rotate Nullable(String),
    pressure Nullable(String),
    vibration Nullable(String),
    model Nullable(String),
    age Nullable(String),
    comp Nullable(String),
    failure Nullable(String),
    label Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),

    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY record_inserted_at;

-- 5. валидные записи
CREATE VIEW staging.azure_valid_view
(
    datetime DateTime,
    machineID UInt8,
    volt Float64,
    rotate Float64,
    pressure Float64,
    vibration Float64,
    model LowCardinality(String),
    age UInt8,
    comp LowCardinality(String),
    failure LowCardinality(String),
    label UInt8,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT *
        FROM staging.azure_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    toDateTime(az.datetime) AS datetime,
    toUInt8(az.machineID) AS machineID,
    toFloat64(az.volt) AS volt,
    toFloat64(az.rotate) AS rotate,
    toFloat64(az.pressure) AS pressure,
    toFloat64(az.vibration) AS vibration,
    az.model,
    toUInt8(az.age) AS age,
    az.comp,
    az.failure,
    toUInt8(az.label) AS label,
    az.record_inserted_at AS raw_record_inserted_at
FROM q0 az
WHERE NOT (
       az._error IS NOT NULL

    OR toDateTimeOrNull(az.datetime) IS NULL

    OR toUInt8OrNull(az.machineID) IS NULL
    OR toUInt8OrNull(az.machineID) NOT BETWEEN 1 AND 100

    OR toFloat64OrNull(az.volt) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.volt))
    OR toFloat64OrNull(az.volt) < 0

    OR toFloat64OrNull(az.rotate) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.rotate))
    OR toFloat64OrNull(az.rotate) < 0

    OR toFloat64OrNull(az.pressure) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.pressure))
    OR toFloat64OrNull(az.pressure) < 0

    OR toFloat64OrNull(az.vibration) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.vibration))
    OR toFloat64OrNull(az.vibration) < 0

    OR az.model IS NULL
    OR az.model NOT IN ('model1','model2','model3','model4')

    OR toUInt8OrNull(az.age) IS NULL

    OR az.comp IS NULL
    OR az.comp NOT IN ('nomaint','comp1','comp2','comp3','comp4')

    OR az.failure IS NULL
    OR az.failure NOT IN ('regular','comp1','comp2','comp3','comp4')

    OR toUInt8OrNull(az.label) IS NULL
    OR toUInt8OrNull(az.label) > 4

    OR (az.failure, toUInt8OrNull(az.label)) NOT IN (
        ('regular',0), ('comp1',1), ('comp2',2),
        ('comp3',3), ('comp4',4)
    )
);

-- 6. ошибочные записи
CREATE VIEW staging.azure_errors_view
(
    datetime Nullable(String),
    machineID Nullable(String),
    volt Nullable(String),
    rotate Nullable(String),
    pressure Nullable(String),
    vibration Nullable(String),
    model Nullable(String),
    age Nullable(String),
    comp Nullable(String),
    failure Nullable(String),
    label Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String)
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT *
        FROM staging.azure_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    datetime,
    machineID,
    volt,
    rotate,
    pressure,
    vibration,
    model,
    age,
    comp,
    failure,
    label,

    _message_timestamp,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,

    record_inserted_at AS raw_record_inserted_at,

    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',

        toDateTimeOrNull(datetime) IS NULL, 'bad_datetime',

        toUInt8OrNull(machineID) IS NULL
            OR toUInt8OrNull(machineID) NOT BETWEEN 1 AND 100, 'bad_machineID',

        toFloat64OrNull(volt) IS NULL
            OR NOT isFinite(toFloat64OrNull(volt))
            OR toFloat64OrNull(volt) < 0, 'bad_volt',

        toFloat64OrNull(rotate) IS NULL
            OR NOT isFinite(toFloat64OrNull(rotate))
            OR toFloat64OrNull(rotate) < 0, 'bad_rotate',

        toFloat64OrNull(pressure) IS NULL
            OR NOT isFinite(toFloat64OrNull(pressure))
            OR toFloat64OrNull(pressure) < 0, 'bad_pressure',

        toFloat64OrNull(vibration) IS NULL
            OR NOT isFinite(toFloat64OrNull(vibration))
            OR toFloat64OrNull(vibration) < 0, 'bad_vibration',

        model IS NULL
            OR model NOT IN ('model1','model2','model3','model4'), 'bad_model',

        toUInt8OrNull(age) IS NULL, 'bad_age',

        comp IS NULL
            OR comp NOT IN ('nomaint','comp1','comp2','comp3','comp4'), 'bad_comp',

        failure IS NULL
            OR failure NOT IN ('regular','comp1','comp2','comp3','comp4'), 'bad_failure',

        toUInt8OrNull(label) IS NULL
            OR toUInt8OrNull(label) > 4, 'bad_label',

        (failure, toUInt8OrNull(label)) NOT IN (
            ('regular',0), ('comp1',1), ('comp2',2),
            ('comp3',3), ('comp4',4)
        ), 'failure_label_mismatch',

        'unknown'
    ) AS error_reason
FROM q0 az
WHERE (
       az._error IS NOT NULL

    OR toDateTimeOrNull(az.datetime) IS NULL

    OR toUInt8OrNull(az.machineID) IS NULL
    OR toUInt8OrNull(az.machineID) NOT BETWEEN 1 AND 100

    OR toFloat64OrNull(az.volt) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.volt))
    OR toFloat64OrNull(az.volt) < 0

    OR toFloat64OrNull(az.rotate) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.rotate))
    OR toFloat64OrNull(az.rotate) < 0

    OR toFloat64OrNull(az.pressure) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.pressure))
    OR toFloat64OrNull(az.pressure) < 0

    OR toFloat64OrNull(az.vibration) IS NULL
    OR NOT isFinite(toFloat64OrNull(az.vibration))
    OR toFloat64OrNull(az.vibration) < 0

    OR az.model IS NULL
    OR az.model NOT IN ('model1','model2','model3','model4')

    OR toUInt8OrNull(az.age) IS NULL

    OR az.comp IS NULL
    OR az.comp NOT IN ('nomaint','comp1','comp2','comp3','comp4')

    OR az.failure IS NULL
    OR az.failure NOT IN ('regular','comp1','comp2','comp3','comp4')

    OR toUInt8OrNull(az.label) IS NULL
    OR toUInt8OrNull(az.label) > 4

    OR (az.failure, toUInt8OrNull(az.label)) NOT IN (
        ('regular',0), ('comp1',1), ('comp2',2),
        ('comp3',3), ('comp4',4)
    )
);

-- Storage

CREATE DATABASE IF NOT EXISTS storage;

CREATE TABLE storage.azure_clean
(
    datetime DateTime,
    machineID UInt8,
    volt Float64,
    rotate Float64,
    pressure Float64,
    vibration Float64,
    model LowCardinality(String),
    age UInt8,
    comp LowCardinality(String),
    failure LowCardinality(String),
    label UInt8,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),

    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX label_set label TYPE set(5) GRANULARITY 1,

    PROJECTION p_daily_model_label
    (
        SELECT
            toDate(datetime) AS event_date,
            model,
            label,
            count() AS cnt,
            avg(volt) AS avg_volt
        GROUP BY event_date, model, label
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(datetime)
ORDER BY (machineID, datetime)
SETTINGS index_granularity = 8192;

-- Data Marts

CREATE DATABASE IF NOT EXISTS data_marts;

CREATE TABLE data_marts.azure_daily_stats
(
    event_date Date,
    machineID UInt8,
    events_cnt AggregateFunction(count),
    failure_cnt AggregateFunction(sum, UInt8),
    vibration_avg AggregateFunction(avg, Float64),
    vibration_min AggregateFunction(min, Float64),
    vibration_max AggregateFunction(max, Float64),
    vibration_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (machineID, event_date);

CREATE MATERIALIZED VIEW data_marts.mv_azure_daily_stats
TO data_marts.azure_daily_stats
(
    event_date Date,
    machineID UInt8,
    events_cnt AggregateFunction(count),
    failure_cnt AggregateFunction(sum, UInt8),
    vibration_avg AggregateFunction(avg, Float64),
    vibration_min AggregateFunction(min, Float64),
    vibration_max AggregateFunction(max, Float64),
    vibration_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    toDate(datetime) AS event_date,
    machineID,
    countState() AS events_cnt,
    sumState(toUInt8(label != 0)) AS failure_cnt,
    avgState(vibration) AS vibration_avg,
    minState(vibration) AS vibration_min,
    maxState(vibration) AS vibration_max,
    quantileTDigestState(0.95)(vibration) AS vibration_p95
FROM storage.azure_clean
GROUP BY event_date, machineID;

CREATE VIEW data_marts.azure_daily_stats_view
(
    event_date Date,
    machineID UInt8,
    events_count UInt64,
    failure_count UInt64,
    avg_vibration Float64,
    min_vibration Float64,
    max_vibration Float64,
    p95_vibration Float32
)
AS
SELECT
    event_date,
    machineID,
    countMerge(events_cnt) AS events_count,
    sumMerge(failure_cnt) AS failure_count,
    avgMerge(vibration_avg) AS avg_vibration,
    minMerge(vibration_min) AS min_vibration,
    maxMerge(vibration_max) AS max_vibration,
    quantileTDigestMerge(0.95)(vibration_p95) AS p95_vibration
FROM data_marts.azure_daily_stats
GROUP BY event_date, machineID;

-- 2. профилирование

-- проверка количества записей
SELECT count()
FROM default.azure_profile;

-- поиск пропусков
SELECT
    countIf(datetime IS NULL OR datetime = '') AS datetime_empty,
    countIf(machineID IS NULL OR machineID = '') AS machineID_empty,
    countIf(volt IS NULL OR volt = '') AS volt_empty,
    countIf(rotate IS NULL OR rotate = '') AS rotate_empty,
    countIf(pressure IS NULL OR pressure = '') AS pressure_empty,
    countIf(vibration IS NULL OR vibration = '') AS vibration_empty,
    countIf(model IS NULL OR model = '') AS model_empty,
    countIf(age IS NULL OR age = '') AS age_empty,
    countIf(comp IS NULL OR comp = '') AS comp_empty,
    countIf(failure IS NULL OR failure = '') AS failure_empty,
    countIf(label IS NULL OR label = '') AS label_empty
FROM default.azure_profile;

-- целочисленные поля
WITH
    toInt64OrNull(machineID) AS machine_num,
    toInt64OrNull(age) AS age_num,
    toInt64OrNull(label) AS label_num
SELECT
    min(machine_num) AS machine_min,
    max(machine_num) AS machine_max,
    uniqExact(machine_num) AS machine_unique,
    countIf(machine_num IS NULL) AS machine_invalid,
    min(age_num) AS age_min,
    max(age_num) AS age_max,
    uniqExact(age_num) AS age_unique,
    countIf(age_num IS NULL) AS age_invalid,
    min(label_num) AS label_min,
    max(label_num) AS label_max,
    uniqExact(label_num) AS label_unique,
    countIf(label_num IS NULL) AS label_invalid
FROM default.azure_profile;

-- вещественные поля
WITH
    toFloat64OrNull(volt) AS v,
    toFloat64OrNull(rotate) AS r,
    toFloat64OrNull(pressure) AS p,
    toFloat64OrNull(vibration) AS vib
SELECT
    min(v) AS volt_min,
    max(v) AS volt_max,
    countIf(v IS NULL OR NOT isFinite(v)) AS volt_invalid,
    min(r) AS rotate_min,
    max(r) AS rotate_max,
    countIf(r IS NULL OR NOT isFinite(r)) AS rotate_invalid,
    min(p) AS pressure_min,
    max(p) AS pressure_max,
    countIf(p IS NULL OR NOT isFinite(p)) AS pressure_invalid,
    min(vib) AS vibration_min,
    max(vib) AS vibration_max,
    countIf(vib IS NULL OR NOT isFinite(vib)) AS vibration_invalid
FROM default.azure_profile;

-- распределение моделей
SELECT model, count()
FROM default.azure_profile
GROUP BY model;

-- распределение компонентов обслуживания
SELECT comp, count()
FROM default.azure_profile
GROUP BY comp;

-- сопоставление неисправностей и их кодов
SELECT failure, label, count()
FROM default.azure_profile
GROUP BY failure, label;

-- временные метки и уникальность комбинаций полей
WITH toDateTimeOrNull(datetime) AS dt
SELECT
    min(dt) AS min_date,
    max(dt) AS max_date,
    countIf(dt IS NULL) AS invalid_dates,
    uniqExact(dt) AS unique_dates,
    uniqExact(machineID, dt) AS unique_machine_dates,
    uniqExact(machineID, dt, comp) AS unique_machine_dates_comp
FROM default.azure_profile;

-- проверка полных дубликатов
SELECT
    count() AS total_rows,
    uniqExact(tuple(
        datetime, machineID, volt, rotate, pressure,
        vibration, model, age, comp, failure, label
    )) AS unique_rows,
    total_rows - unique_rows AS duplicate_rows
FROM default.azure_profile;

-- 3. проверка качества данных
SELECT
    multiIf(
        toDateTimeOrNull(datetime) IS NULL, 'bad_datetime',

        toUInt8OrNull(machineID) IS NULL
            OR toUInt8OrNull(machineID) NOT BETWEEN 1 AND 100, 'bad_machineID',

        toFloat64OrNull(volt) IS NULL
            OR NOT isFinite(toFloat64OrNull(volt))
            OR toFloat64OrNull(volt) < 0, 'bad_volt',

        toFloat64OrNull(rotate) IS NULL
            OR NOT isFinite(toFloat64OrNull(rotate))
            OR toFloat64OrNull(rotate) < 0, 'bad_rotate',

        toFloat64OrNull(pressure) IS NULL
            OR NOT isFinite(toFloat64OrNull(pressure))
            OR toFloat64OrNull(pressure) < 0, 'bad_pressure',

        toFloat64OrNull(vibration) IS NULL
            OR NOT isFinite(toFloat64OrNull(vibration))
            OR toFloat64OrNull(vibration) < 0, 'bad_vibration',

        model IS NULL
            OR model NOT IN ('model1', 'model2', 'model3', 'model4'), 'bad_model',

        toUInt8OrNull(age) IS NULL, 'bad_age',

        comp IS NULL
            OR comp NOT IN ('nomaint', 'comp1', 'comp2', 'comp3', 'comp4'), 'bad_comp',

        failure IS NULL
            OR failure NOT IN ('regular', 'comp1', 'comp2', 'comp3', 'comp4'), 'bad_failure',

        toUInt8OrNull(label) IS NULL
            OR toUInt8OrNull(label) > 4, 'bad_label',

        (failure, toUInt8OrNull(label)) NOT IN (
            ('regular', 0), ('comp1', 1), ('comp2', 2),
            ('comp3', 3), ('comp4', 4)
        ), 'failure_label_mismatch',

        'valid'
    ) AS result,
    count()
FROM default.azure_profile
GROUP BY result;

-- тест на искусственных строках
SELECT
    multiIf(
        toDateTimeOrNull(datetime) IS NULL, 'bad_datetime',

        toUInt8OrNull(machineID) IS NULL
            OR toUInt8OrNull(machineID) NOT BETWEEN 1 AND 100, 'bad_machineID',

        toFloat64OrNull(volt) IS NULL
            OR NOT isFinite(toFloat64OrNull(volt))
            OR toFloat64OrNull(volt) < 0, 'bad_volt',

        toFloat64OrNull(rotate) IS NULL
            OR NOT isFinite(toFloat64OrNull(rotate))
            OR toFloat64OrNull(rotate) < 0, 'bad_rotate',

        toFloat64OrNull(pressure) IS NULL
            OR NOT isFinite(toFloat64OrNull(pressure))
            OR toFloat64OrNull(pressure) < 0, 'bad_pressure',

        toFloat64OrNull(vibration) IS NULL
            OR NOT isFinite(toFloat64OrNull(vibration))
            OR toFloat64OrNull(vibration) < 0, 'bad_vibration',

        model IS NULL
            OR model NOT IN ('model1', 'model2', 'model3', 'model4'), 'bad_model',

        toUInt8OrNull(age) IS NULL, 'bad_age',

        comp IS NULL
            OR comp NOT IN ('nomaint', 'comp1', 'comp2', 'comp3', 'comp4'), 'bad_comp',

        failure IS NULL
            OR failure NOT IN ('regular', 'comp1', 'comp2', 'comp3', 'comp4'), 'bad_failure',

        toUInt8OrNull(label) IS NULL
            OR toUInt8OrNull(label) > 4, 'bad_label',

        (failure, toUInt8OrNull(label)) NOT IN (
            ('regular', 0), ('comp1', 1), ('comp2', 2),
            ('comp3', 3), ('comp4', 4)
        ), 'failure_label_mismatch',

        'valid'
    ) AS result,
    count()
FROM values(
    'datetime Nullable(String), machineID Nullable(String),
    volt Nullable(String), rotate Nullable(String),
    pressure Nullable(String), vibration Nullable(String),
    model Nullable(String), age Nullable(String),
    comp Nullable(String), failure Nullable(String),
    label Nullable(String)',

    ('2015-01-01 06:00:00','1','170','400','100','45','model3','18','nomaint','regular','0'),
    ('2015-01-01 06:00:00','101','170','400','100','45','model3','18','nomaint','regular','0'),
    ('2015-01-01 06:00:00','1','170','400','100','45','model3','-1','nomaint','regular','0'),
    ('2015-01-01 06:00:00','1','170','400','100','45','model3','256','nomaint','regular','0'),
    ('2015-01-01 06:00:00','1','NaN','400','100','45','model3','18','nomaint','regular','0'),
    ('2015-01-01 06:00:00','1','170','400',NULL,'45','model3','18','nomaint','regular','0'),
    ('2015-01-01 06:00:00','1','170','400','100','45','model9','18','nomaint','regular','0'),
    ('2015-01-01 06:00:00','1','170','400','100','45','model3','18','nomaint','comp2','3')
)
GROUP BY result;

-- 4. проверка работы конвейера

-- распределение сообщений по партициям
SELECT _partition, count()
FROM staging.azure_raw
GROUP BY _partition
ORDER BY _partition;

-- проверка уникальности сообщений Kafka
SELECT
    count() AS total_rows,
    uniqExact(_topic, _partition, _offset) AS unique_messages
FROM staging.azure_raw;

-- проверка контрольной пачки
SELECT 'valid' AS result, count()
FROM staging.azure_valid_view(
    inserted_at_start = '2000-01-01 00:00:00',
    inserted_at_end = '2099-01-01 00:00:00'
)
UNION ALL
SELECT error_reason AS result, count()
FROM staging.azure_errors_view(
    inserted_at_start = '2000-01-01 00:00:00',
    inserted_at_end = '2099-01-01 00:00:00'
)
GROUP BY error_reason;

-- баланс после обработки потока
SELECT
    (SELECT count() FROM staging.azure_raw) AS raw,
    (SELECT count() FROM storage.azure_clean) AS clean,
    (SELECT count() FROM staging.azure_errors) AS errors,
    (SELECT sum(events_count) FROM data_marts.azure_daily_stats_view) AS mart;

-- причины ошибок и примеры битых сообщений
SELECT error_reason, count()
FROM staging.azure_errors
GROUP BY error_reason;

SELECT _partition, _offset, _error, _raw_message
FROM staging.azure_errors
WHERE error_reason = 'kafka_json_parse_error'
LIMIT 3;

-- пример готовой аналитической витрины
SELECT *
FROM data_marts.azure_daily_stats_view
ORDER BY event_date, machineID
LIMIT 10;

-- 5. проверка оптимизаций

-- 5.1. проекция
EXPLAIN indexes = 1
SELECT toDate(datetime) AS event_date, model, label,
       count() AS cnt, avg(volt) AS avg_volt
FROM storage.azure_clean
GROUP BY event_date, model, label
SETTINGS optimize_use_projections = 1;

SELECT toDate(datetime) AS event_date, model, label,
       count() AS cnt, avg(volt) AS avg_volt
FROM storage.azure_clean
GROUP BY event_date, model, label
SETTINGS optimize_use_projections = 0, use_query_cache = 0;

SELECT toDate(datetime) AS event_date, model, label,
       count() AS cnt, avg(volt) AS avg_volt
FROM storage.azure_clean
GROUP BY event_date, model, label
SETTINGS optimize_use_projections = 1, use_query_cache = 0;

-- 5.2. skip-индекс set
EXPLAIN indexes = 1
SELECT count()
FROM storage.azure_clean
WHERE label = 3
SETTINGS use_skip_indexes = 1, optimize_use_projections = 0;

SELECT count()
FROM storage.azure_clean
WHERE label = 3
SETTINGS use_skip_indexes = 0, optimize_use_projections = 0, use_query_cache = 0;

SELECT count()
FROM storage.azure_clean
WHERE label = 3
SETTINGS use_skip_indexes = 1, optimize_use_projections = 0, use_query_cache = 0;

-- 5.3. skip-индекс minmax
SELECT max(raw_record_inserted_at)
FROM storage.azure_clean;

EXPLAIN indexes = 1
SELECT count()
FROM storage.azure_clean
WHERE raw_record_inserted_at >= '2026-12-22 19:14:02.158'
SETTINGS use_skip_indexes = 1, optimize_use_projections = 0;

SELECT count()
FROM storage.azure_clean
WHERE raw_record_inserted_at >= '2026-12-22 19:14:02.158'
SETTINGS use_skip_indexes = 0, optimize_use_projections = 0, use_query_cache = 0;

SELECT count()
FROM storage.azure_clean
WHERE raw_record_inserted_at >= '2026-12-22 19:14:02.158'
SETTINGS use_skip_indexes = 1, optimize_use_projections = 0, use_query_cache = 0;

-- 5.4. сравнение трёх слоёв
SELECT toDate(datetime) AS event_date, machineID,
       count() AS events_count, avg(vibration) AS avg_vibration
FROM staging.azure_valid_view(
    inserted_at_start = '2000-01-01 00:00:00',
    inserted_at_end = '2099-01-01 00:00:00'
)
GROUP BY event_date, machineID
SETTINGS use_query_cache = 0;

SELECT toDate(datetime) AS event_date, machineID,
       count() AS events_count, avg(vibration) AS avg_vibration
FROM storage.azure_clean
GROUP BY event_date, machineID
SETTINGS use_query_cache = 0;

SELECT event_date, machineID, events_count, avg_vibration
FROM data_marts.azure_daily_stats_view
SETTINGS use_query_cache = 0;

-- 5.5. журнал запросов
SYSTEM FLUSH LOGS;

SELECT
    if(query LIKE '%optimize_use_projections = 1%', 'ON', 'OFF') AS proj,
    query_duration_ms,
    read_rows,
    read_bytes,
    formatReadableSize(read_bytes) AS read_size
FROM system.query_log
WHERE type = 'QueryFinish'
    AND query LIKE '%avg(volt)%'
    AND query LIKE '%optimize_use_projections%'
    AND query LIKE '%use_query_cache = 0%'
    AND query NOT LIKE '%system.query_log%'
    AND query NOT LIKE '%EXPLAIN%'
ORDER BY event_time_microseconds DESC
LIMIT 1 BY proj;

SELECT
    if(query LIKE '%use_skip_indexes = 1%', 'ON', 'OFF') AS idx,
    query_duration_ms,
    read_rows,
    read_bytes,
    formatReadableSize(read_bytes) AS read_size
FROM system.query_log
WHERE type = 'QueryFinish'
    AND query LIKE '%use_skip_indexes%'
    AND query LIKE '%label = 3%'
    AND query LIKE '%use_query_cache = 0%'
    AND query NOT LIKE '%system.query_log%'
    AND query NOT LIKE '%EXPLAIN%'
ORDER BY event_time_microseconds DESC
LIMIT 1 BY idx;

SELECT
    if(query LIKE '%use_skip_indexes = 1%', 'ON', 'OFF') AS idx,
    query_duration_ms,
    read_rows,
    read_bytes,
    formatReadableSize(read_bytes) AS read_size
FROM system.query_log
WHERE type = 'QueryFinish'
    AND query LIKE '%use_skip_indexes%'
    AND query LIKE '%2026-12-22 19:14:02.158%'
    AND query LIKE '%use_query_cache = 0%'
    AND query NOT LIKE '%system.query_log%'
    AND query NOT LIKE '%EXPLAIN%'
ORDER BY event_time_microseconds DESC
LIMIT 1 BY idx;

SELECT
    multiIf(
        query LIKE '%staging.azure_valid_view%', 'Staging',
        query LIKE '%storage.azure_clean%', 'Storage',
        'Data Marts'
    ) AS layer,
    query_duration_ms,
    read_rows,
    read_bytes,
    formatReadableSize(read_bytes) AS read_size
FROM system.query_log
WHERE type = 'QueryFinish'
    AND query LIKE '%avg_vibration%'
    AND (query LIKE '%staging.azure_valid_view%'
        OR query LIKE '%storage.azure_clean%'
        OR query LIKE '%data_marts.azure_daily_stats_view%')
    AND query LIKE '%use_query_cache = 0%'
    AND query NOT LIKE '%system.query_log%'
    AND query NOT LIKE '%EXPLAIN%'
ORDER BY event_time_microseconds DESC
LIMIT 1 BY layer;

-- объём активных частей для оценки масштабирования
SELECT
    database,
    table,
    sum(rows) AS rows,
    sum(bytes_on_disk) AS bytes,
    formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE active
    AND database IN ('staging', 'storage', 'data_marts')
GROUP BY database, table
ORDER BY database, table;
