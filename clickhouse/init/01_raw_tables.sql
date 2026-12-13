CREATE DATABASE IF NOT EXISTS fingard;

-- 1. TRANSACTIONS (RAW)
CREATE TABLE IF NOT EXISTS fingard.raw_transactions
(
    transaction_id String,
    client_id String,
    card_id String,
    merchant_id String,
    amount String,
    currency String,
    transaction_type String,
    country String,
    city String,
    device_id String,
    event_datetime String,
    status String,
    ingestion_datetime DateTime DEFAULT now(),
    kafka_topic String,
    kafka_partition Int32,
    kafka_offset Int64
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(ingestion_datetime)
ORDER BY (client_id, event_datetime);

CREATE TABLE IF NOT EXISTS fingard.kafka_transactions_queue
(
    transaction_id String,
    client_id String,
    card_id String,
    merchant_id String,
    amount String,
    currency String,
    transaction_type String,
    country String,
    city String,
    device_id String,
    event_datetime String,
    status String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'transactions.events',
    kafka_group_name = 'clickhouse_transactions_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2;

CREATE MATERIALIZED VIEW IF NOT EXISTS fingard.mv_transactions_to_raw
TO fingard.raw_transactions
AS SELECT
    transaction_id,
    client_id,
    card_id,
    merchant_id,
    amount,
    currency,
    transaction_type,
    country,
    city,
    device_id,
    event_datetime,
    status,
    now() AS ingestion_datetime,
    _topic AS kafka_topic,
    toInt32(_partition) AS kafka_partition,
    toInt64(_offset) AS kafka_offset
FROM fingard.kafka_transactions_queue;

-- 2. AUTHORIZATIONS (RAW)
CREATE TABLE IF NOT EXISTS fingard.raw_authorizations
(
    authorization_id String,
    transaction_id String,
    client_id String,
    card_id String,
    auth_code String,
    status String,
    decline_reason String,
    event_datetime String,
    ingestion_datetime DateTime DEFAULT now(),
    kafka_topic String,
    kafka_partition Int32,
    kafka_offset Int64
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(ingestion_datetime)
ORDER BY (client_id, event_datetime);

CREATE TABLE IF NOT EXISTS fingard.kafka_authorizations_queue
(
    authorization_id String,
    transaction_id String,
    client_id String,
    card_id String,
    auth_code String,
    status String,
    decline_reason String,
    event_datetime String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'authorization.events',
    kafka_group_name = 'clickhouse_authorizations_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS fingard.mv_authorizations_to_raw
TO fingard.raw_authorizations
AS SELECT
    authorization_id,
    transaction_id,
    client_id,
    card_id,
    auth_code,
    status,
    decline_reason,
    event_datetime,
    now() AS ingestion_datetime,
    _topic AS kafka_topic,
    toInt32(_partition) AS kafka_partition,
    toInt64(_offset) AS kafka_offset
FROM fingard.kafka_authorizations_queue;

-- 3. DEVICE EVENTS (RAW)
CREATE TABLE IF NOT EXISTS fingard.raw_device_events
(
    event_id String,
    device_id String,
    client_id String,
    event_type String,
    ip_address String,
    country String,
    city String,
    event_datetime String,
    ingestion_datetime DateTime DEFAULT now(),
    kafka_topic String,
    kafka_partition Int32,
    kafka_offset Int64
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(ingestion_datetime)
ORDER BY (client_id, event_datetime);

CREATE TABLE IF NOT EXISTS fingard.kafka_device_events_queue
(
    event_id String,
    device_id String,
    client_id String,
    event_type String,
    ip_address String,
    country String,
    city String,
    event_datetime String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'device.events',
    kafka_group_name = 'clickhouse_device_events_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS fingard.mv_device_events_to_raw
TO fingard.raw_device_events
AS SELECT
    event_id,
    device_id,
    client_id,
    event_type,
    ip_address,
    country,
    city,
    event_datetime,
    now() AS ingestion_datetime,
    _topic AS kafka_topic,
    toInt32(_partition) AS kafka_partition,
    toInt64(_offset) AS kafka_offset
FROM fingard.kafka_device_events_queue;