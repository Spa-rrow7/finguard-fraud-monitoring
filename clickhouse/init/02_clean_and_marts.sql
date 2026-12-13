-- 1. CLEAN LAYER
CREATE TABLE IF NOT EXISTS fingard.clean_transactions
(
    transaction_id String,
    client_id String,
    card_id String,
    merchant_id String,
    amount Decimal64(2),
    currency String,
    transaction_type String,
    country String,
    city String,
    device_id String,
    event_datetime DateTime,
    status String,
    ingestion_datetime DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(event_datetime)
ORDER BY (client_id, event_datetime, transaction_id);

-- 2. QUARANTINE LAYER
CREATE TABLE IF NOT EXISTS fingard.quarantine_transactions
(
    transaction_id String,
    raw_payload String,
    quarantine_reasons Array(String),
    quarantined_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(quarantined_at)
ORDER BY (quarantined_at, transaction_id);

-- 3. DATA QUALITY MATERIALIZED VIEWS
CREATE MATERIALIZED VIEW IF NOT EXISTS fingard.mv_data_quality
TO fingard.clean_transactions
AS
WITH
    toDecimal64OrNull(
        replaceRegexpAll(replaceOne(raw_transactions.amount, ',', '.'), '[^0-9.-]', ''),
        2
    ) AS parsed_amount,
    parseDateTimeBestEffortOrNull(raw_transactions.event_datetime) AS parsed_datetime
SELECT
    transaction_id,
    client_id,
    card_id,
    merchant_id,
    parsed_amount AS amount,
    currency,
    transaction_type,
    country,
    city,
    device_id,
    parsed_datetime AS event_datetime,
    status,
    now() AS ingestion_datetime
FROM fingard.raw_transactions
WHERE
    parsed_amount IS NOT NULL
    AND parsed_amount > 0
    AND currency IN ('RUB', 'USD', 'EUR', 'TRY', 'AED')
    AND parsed_datetime IS NOT NULL
    AND client_id != ''
    AND card_id != ''
    AND device_id != '';

CREATE MATERIALIZED VIEW IF NOT EXISTS fingard.mv_quarantine
TO fingard.quarantine_transactions
AS
WITH
    toDecimal64OrNull(
        replaceRegexpAll(replaceOne(raw_transactions.amount, ',', '.'), '[^0-9.-]', ''),
        2
    ) AS parsed_amount,
    parseDateTimeBestEffortOrNull(raw_transactions.event_datetime) AS parsed_datetime
SELECT
    transaction_id,
    formatRow('JSONEachRow',
        transaction_id, client_id, card_id, merchant_id, amount,
        currency, transaction_type, country, city, device_id, event_datetime, status
    ) AS raw_payload,
    arrayFilter(x -> x != '', [
        if(parsed_amount IS NULL, 'invalid_amount_format', ''),
        if(parsed_amount IS NOT NULL AND parsed_amount <= 0, 'amount_not_positive', ''),
        if(currency NOT IN ('RUB', 'USD', 'EUR', 'TRY', 'AED'), 'unknown_currency', ''),
        if(parsed_datetime IS NULL, 'invalid_timestamp', ''),
        if(client_id = '', 'missing_client_id', ''),
        if(card_id = '', 'missing_card_id', ''),
        if(device_id = '', 'missing_device_id', '')
    ]) AS quarantine_reasons,
    now() AS quarantined_at
FROM fingard.raw_transactions
WHERE
    parsed_amount IS NULL
    OR parsed_amount <= 0
    OR currency NOT IN ('RUB', 'USD', 'EUR', 'TRY', 'AED')
    OR parsed_datetime IS NULL
    OR client_id = ''
    OR card_id = ''
    OR device_id = '';

-- 4. FRAUD ALERTS & RISK PROFILES MARTS
CREATE TABLE IF NOT EXISTS fingard.fraud_alerts
(
    client_id String,
    rule_name String,
    transaction_id String,
    event_datetime DateTime,
    alert_details String,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(event_datetime)
ORDER BY (rule_name, transaction_id);

CREATE TABLE IF NOT EXISTS fingard.client_risk_profiles
(
    client_id String,
    transactions_24h Int64,
    transactions_7d Int64,
    transactions_30d Int64,
    avg_amount_30d Float64,
    median_amount_30d Float64,
    max_amount_30d Float64,
    std_amount_30d Float64,
    total_amount_30d Float64,
    unique_merchants_30d Int64,
    unique_devices_30d Int64,
    unique_countries_30d Int64,
    unique_cities_30d Int64,
    unique_cards_30d Int64,
    night_transactions_30d Int64,
    declined_transactions_24h Int64,
    declined_transactions_30d Int64,
    international_transactions_7d Int64,
    new_device_24h_raw Int64,
    high_velocity Int32,
    impossible_travel Int32,
    cashout_pattern Int32,
    risk_score Int32,
    calculated_at DateTime
)
ENGINE = ReplacingMergeTree()
ORDER BY client_id;
