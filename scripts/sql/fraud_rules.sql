-- Правило 1: Velocity (Более 10 операций за 5 минут)
INSERT INTO fingard.fraud_alerts (client_id, rule_name, transaction_id, event_datetime, alert_details)
WITH (
    SELECT if(count() = 0, toDateTime('2000-01-01 00:00:00'), max(event_datetime) - INTERVAL 15 MINUTE)
    FROM fingard.fraud_alerts WHERE rule_name = 'high_velocity'
) AS last_ts
SELECT
    client_id,
    'high_velocity',
    transaction_id,
    event_datetime,
    concat('Count: ', toString(cnt), ' operations in 5 min') AS alert_details
FROM (
    SELECT
        client_id,
        transaction_id,
        event_datetime,
        count() OVER (
            PARTITION BY client_id
            ORDER BY event_datetime
            RANGE BETWEEN 300 PRECEDING AND CURRENT ROW
        ) AS cnt
    FROM fingard.clean_transactions
    WHERE event_datetime >= last_ts
)
WHERE cnt > 10
  AND (transaction_id, 'high_velocity') NOT IN (
      SELECT transaction_id, rule_name FROM fingard.fraud_alerts WHERE rule_name = 'high_velocity'
  )
LIMIT 1 BY transaction_id;

-- Правило 2: Резкий рост суммы (Текущая > Средняя за 30 дней * 10)
INSERT INTO fingard.fraud_alerts (client_id, rule_name, transaction_id, event_datetime, alert_details)
WITH (
    SELECT if(count() = 0, toDateTime('2000-01-01 00:00:00'), max(event_datetime))
    FROM fingard.fraud_alerts WHERE rule_name = 'large_amount_growth'
) AS last_ts
SELECT
    t.client_id,
    'large_amount_growth',
    t.transaction_id,
    t.event_datetime,
    concat('Amount: ', toString(t.amount), ' (Avg: ', toString(round(a.avg_30d, 2)), ')') AS alert_details
FROM fingard.clean_transactions t
INNER JOIN (
    SELECT client_id, avg(amount) AS avg_30d
    FROM fingard.clean_transactions
    GROUP BY client_id
) a ON t.client_id = a.client_id
WHERE t.event_datetime >= last_ts
  AND t.amount > (a.avg_30d * 10)
  AND (t.transaction_id, 'large_amount_growth') NOT IN (
      SELECT transaction_id, rule_name FROM fingard.fraud_alerts WHERE rule_name = 'large_amount_growth'
  )
LIMIT 1 BY t.transaction_id;

-- Правило 3: Impossible Travel (Смена страны менее чем за 60 минут)
INSERT INTO fingard.fraud_alerts (client_id, rule_name, transaction_id, event_datetime, alert_details)
WITH (
    SELECT if(count() = 0, toDateTime('2000-01-01 00:00:00'), max(event_datetime) - INTERVAL 1 HOUR)
    FROM fingard.fraud_alerts WHERE rule_name = 'impossible_travel'
) AS last_ts
SELECT
    client_id,
    'impossible_travel',
    transaction_id,
    event_datetime,
    concat('Moved from ', prev_country, ' to ', country, ' in ', toString(dateDiff('minute', prev_datetime, event_datetime)), ' min') AS alert_details
FROM (
    SELECT
        client_id,
        transaction_id,
        country,
        event_datetime,
        any(country) OVER (PARTITION BY client_id ORDER BY event_datetime ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS prev_country,
        any(event_datetime) OVER (PARTITION BY client_id ORDER BY event_datetime ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS prev_datetime
    FROM fingard.clean_transactions
    WHERE event_datetime >= last_ts
)
WHERE prev_country != ''
  AND country != prev_country
  AND dateDiff('minute', prev_datetime, event_datetime) < 60
  AND (transaction_id, 'impossible_travel') NOT IN (
      SELECT transaction_id, rule_name FROM fingard.fraud_alerts WHERE rule_name = 'impossible_travel'
  )
LIMIT 1 BY transaction_id;

-- Правило 4: Новое устройство для клиента + Крупная операция
INSERT INTO fingard.fraud_alerts (client_id, rule_name, transaction_id, event_datetime, alert_details)
WITH (
    SELECT if(count() = 0, toDateTime('2000-01-01 00:00:00'), max(event_datetime))
    FROM fingard.fraud_alerts WHERE rule_name = 'new_device_large_amount'
) AS last_ts
SELECT
    t.client_id,
    'new_device_large_amount',
    t.transaction_id,
    t.event_datetime,
    concat('Amount: ', toString(t.amount), ' on new device ', t.device_id) AS alert_details
FROM fingard.clean_transactions t
INNER JOIN (
    SELECT client_id, device_id, min(event_datetime) AS first_seen
    FROM fingard.clean_transactions
    GROUP BY client_id, device_id
) d ON t.client_id = d.client_id AND t.device_id = d.device_id
WHERE t.event_datetime >= last_ts
  AND t.amount > 50000
  AND t.event_datetime = d.first_seen
  AND (t.transaction_id, 'new_device_large_amount') NOT IN (
      SELECT transaction_id, rule_name FROM fingard.fraud_alerts WHERE rule_name = 'new_device_large_amount'
  )
LIMIT 1 BY t.transaction_id;

-- Правило 5: Card Testing (Мелкий отказ -> Крупный успех)
INSERT INTO fingard.fraud_alerts (client_id, rule_name, transaction_id, event_datetime, alert_details)
WITH (
    SELECT if(count() = 0, toDateTime('2000-01-01 00:00:00'), max(event_datetime) - INTERVAL 1 HOUR)
    FROM fingard.fraud_alerts WHERE rule_name = 'card_testing'
) AS last_ts
SELECT
    client_id,
    'card_testing',
    transaction_id,
    event_datetime,
    concat('Approved: ', toString(amount), ' after declined: ', toString(prev_amount)) AS alert_details
FROM (
    SELECT
        client_id,
        transaction_id,
        amount,
        status,
        event_datetime,
        any(status) OVER (PARTITION BY client_id ORDER BY event_datetime ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS prev_status,
        any(amount) OVER (PARTITION BY client_id ORDER BY event_datetime ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS prev_amount
    FROM fingard.clean_transactions
    WHERE event_datetime >= last_ts
)
WHERE status = 'approved'
  AND amount > 10000
  AND prev_status = 'declined'
  AND prev_amount < 1000
  AND (transaction_id, 'card_testing') NOT IN (
      SELECT transaction_id, rule_name FROM fingard.fraud_alerts WHERE rule_name = 'card_testing'
  )
LIMIT 1 BY transaction_id;

-- Правило 6: Cash-out (Крупный перевод или снятие)
INSERT INTO fingard.fraud_alerts (client_id, rule_name, transaction_id, event_datetime, alert_details)
WITH (
    SELECT if(count() = 0, toDateTime('2000-01-01 00:00:00'), max(event_datetime))
    FROM fingard.fraud_alerts WHERE rule_name = 'cashout_pattern'
) AS last_ts
SELECT
    client_id,
    'cashout_pattern',
    transaction_id,
    event_datetime,
    concat('Large cashout: ', toString(amount)) AS alert_details
FROM fingard.clean_transactions
WHERE event_datetime >= last_ts
  AND transaction_type IN ('transfer', 'cashout')
  AND amount > 50000
  AND (transaction_id, 'cashout_pattern') NOT IN (
      SELECT transaction_id, rule_name FROM fingard.fraud_alerts WHERE rule_name = 'cashout_pattern'
  )
LIMIT 1 BY transaction_id;
