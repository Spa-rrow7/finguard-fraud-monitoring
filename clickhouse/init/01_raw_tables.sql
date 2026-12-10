-- 1. Таблица для сырых транзакций
CREATE TABLE IF NOT EXISTS fingard.raw_transactions
(
    transaction_id String,
    client_id String,
    card_id String,
    merchant_id String,
    amount String, -- СТРОГО СТРОКА! (Сохраняем "48 990,00" как есть)
    currency String,
    transaction_type String,
    country String,
    city String,
    device_id String,
    event_datetime String, -- Тоже строка, чтобы не упасть на кривом формате
    status String,
    -- Метаданные Kafka
    ingestion_datetime DateTime DEFAULT now(),
    kafka_topic String,
    kafka_partition Int32,
    kafka_offset Int64
)
ENGINE = MergeTree()
ORDER BY (client_id, event_datetime)
PARTITION BY toYYYYMM(now());

--2. Таблица-движок для чтения из Kafka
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
    status String,
    -- Служебные поля Kafka
    kafka_topic String DEFAULT 'transactions.events',
    kafka_partition Int32,
    kafka_offset Int64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'transactions.events',
    kafka_group_name = 'clickhouse_transactions_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2;

-- 3. Materialized View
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
    kafka_topic,
    kafka_partition,
    kafka_offset
FROM fingard.kafka_transactions_queue;