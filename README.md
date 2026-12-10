
Сквозная Data Engineering платформа для потокового мониторинга финансовых транзакций, контроля качества данных (Data Quality), поведенческого скоринга клиентов и выявления мошеннических паттернов (фрода) в режиме, близком к реальному времени.

---

## 📊 Дашборды мониторинга (Grafana)

### 1. Операционный дашборд руководителя Antifraud
![Antifraud Overview Dashboard](docs/antifraud.png)

*Отслеживает ключевые метрики в реальном времени: Transactions per minute (TPM), объём транзакций, долю Approved/Declined, географию и валюты операций, количество срабатываний по правилам (High Velocity, Impossible Travel, New Device), процент карантина данных (`Quarantine %`), распределение клиентов по `Risk Score` и ТОП-20 подозрительных клиентов. Поддерживает фильтрацию по `client_id`, `country`, `currency` и `transaction_type`.*

### 2. Карточка расследования «Client 360»
![Client 360 Dashboard](docs/client_360.png)

*Позволяет аналитику выбрать конкретного клиента (например, `client-00421` или `client-09899`) и увидеть его итоговый `Risk Score`, хронологию сумм операций, список используемых устройств, географию входов, историю транзакций и сработавшие антифрод-правила.*

---

## 🏗️ Архитектура решения

Пайплайн реализован по медальонной архитектуре (**Raw → Clean / Quarantine → Marts**) и объединяет потоковую (Streaming) и пакетную (Batch) обработку данных:

```text
[Python Generator] ──(CSV)──▶ [PostgreSQL: Master Data]
       │
       ▼ (JSON Events: transactions, authorizations, devices)
 [Apache Kafka]
       │
       ▼ (Kafka Engine + Materialized Views)
 [ClickHouse: RAW Layer]
       │
       ├──(MV Data Quality)──▶ [ClickHouse: CLEAN Layer] ──(Airflow 5m)──▶ [Fraud Alerts Mart] ──▶ [Grafana]
       │                              │
       │                              ▼ (PySpark Batch + Airflow @daily)
       │                     [21 Behavioral Features & Risk Score (0–100)]
       │                              │
       │                              ├──▶ [ClickHouse: client_risk_profiles] ──▶ [Grafana]
       │                              ├──▶ [S3: risk-analytics/client_risk_*.parquet]
       │                              └──▶ [S3: risk-investigations/ (при risk_score >= 80)]
       │
       └──(MV Quarantine)────▶ [ClickHouse: QUARANTINE Layer]
```

### Основные компоненты пайплайна:

1. **Data Generation (`scripts/generator.py`):**
   * Генерация мастер-данных (10 000 клиентов, 12 000 счетов, 15 000 карт, 20 000 устройств, 2 000 мерчантов) и 500 000 транзакций на основе индивидуального поведенческого профиля каждого клиента.
   * Внедрение 3–5% скрытых аномалий (*Account Takeover*, *Impossible Travel*, *Card Testing*, *Rapid Transactions*, *Cash-out*) и намеренно искажённых записей для тестирования слоя Data Quality.
2. **Master Data Storage (`PostgreSQL 16`):**
   * Реляционное хранилище справочников со связями PK/FK, индексами и массовой загрузкой через `COPY` (`scripts/load_to_postgres.py`).
3. **Streaming Ingestion (`Apache Kafka`):**
   * Три независимых топика событий: `transactions.events`, `authorization.events`, `device.events`.
4. **Raw Storage (`ClickHouse 24.3`):**
   * Таблицы `raw_transactions`, `raw_authorizations`, `raw_device_events` сохраняют входящие события без изменений вместе с метаданными брокера (`_topic`, `_partition`, `_offset`, `ingestion_datetime`).
5. **Streaming Data Quality & Quarantine (`ClickHouse Materialized Views`):**
   * Валидные транзакции очищаются (парсинг строковых сумм вида `"48 990,00"` в `Decimal64(2)`, нормализация дат) и записываются в `clean_transactions`.
   * Некорректные записи попадают в `quarantine_transactions` с массивом причин отбраковки (`invalid_amount_format`, `unknown_currency`, `invalid_timestamp`, `missing_device_id` и др.).
6. **Fraud Rules & Orchestration (`Apache Airflow`):**
   * **`fingard_fraud_rules` (каждые 5 минут):** инкрементальный SQL-пайплайн с оконными функциями для детекции 6 антифрод-правил (*High Velocity*, *Large Amount Growth*, *Impossible Travel*, *New Device + Large Amount*, *Card Testing*, *Cash-out*) с дедупликацией в `fraud_alerts` (`ReplacingMergeTree`).
   * **`fingard_daily_risk_pipeline` (ежедневно `@daily`):** ветвящийся граф контроля качества и скоринга (`check_sources` → параллельные `load_clients` и `validate_transactions` → `build_behavior_profile` → `calculate_risk` → параллельные `export_s3` и `refresh_dashboard`).
7. **Feature Engineering & Risk Scoring (`PySpark 3.5`):**
   * Расчёт 21 поведенческого признака по каждому клиенту за окна 24ч / 7д / 30д и вычисление итогового `risk_score` (0–100).
8. **Cloud Object Storage (`Selectel S3 / MinIO`):**
   * Ежедневная выгрузка витрины скоринга в бакет `s3://risk-analytics/client_risk_YYYY_MM_DD.parquet`.
   * Выгрузка детализированных транзакций по критическим клиентам (`risk_score >= 80`) в бакет `s3://risk-investigations/`.
9. **BI & Provisioning (`Grafana 11`):**
   * Автоматический провижининг источников данных и двух дашбордов (**Antifraud Overview** и **Client 360**) при старте контейнера.

---

## 🛠️ Стек технологий

* **Языки:** Python 3.11+, SQL
* **Инфраструктура и оркестрация:** Docker, Docker Compose, Apache Airflow
* **Базы данных и хранилища:** PostgreSQL 16, ClickHouse 24.3, Selectel S3 / MinIO (Parquet)
* **Стриминг и Big Data:** Apache Kafka (Confluent), PySpark 3.5
* **Визуализация:** Grafana 11

---

## 📂 Структура проекта

```text
├── airflow/
│   └── dags/
│       ├── fingard_fraud_rules.py          # Инкрементальный DAG антифрод-правил (каждые 5 мин)
│       └── fingard_daily_risk_pipeline.py  # Ежедневный ветвящийся DAG скоринга и выгрузки в S3
├── clickhouse/
│   └── init/                               # DDL-скрипты (RAW, CLEAN, QUARANTINE, MART)
├── data/                                   # Сгенерированные CSV и локальные Parquet (в .gitignore)
├── docs/                                   # Скриншоты дашбордов для документации
│   ├── dashboard.png
│   └── client_360.png
├── grafana/
│   └── provisioning/
│       ├── dashboards/                     # JSON-дашборды (Antifraud Overview, Client 360) и dashboards.yml
│       └── datasources/                    # Конфигурация подключения к ClickHouse (datasources.yml)
├── notebooks/
│   └── PySpark.ipynb                       # Расчёт 21 поведенческого признака, Risk Score и запись в S3/CH
├── postgres/
│   └── init/                               # DDL-скрипты инициализации мастер-таблиц и индексов
├── scripts/
│   ├── sql/
│   │   └── fraud_rules.sql                 # SQL-запросы 6 оконных правил фрод-мониторинга
│   ├── create_topics.py                    # Создание топиков в Apache Kafka
│   ├── generator.py                        # Генератор справочников и потока транзакций с аномалиями
│   ├── load_to_postgres.py                 # Загрузка CSV в PostgreSQL через COPY
│   └── producer.py                         # Продюсер событий в Kafka
├── .env.example                            # Шаблон переменных окружения
├── .gitignore                              # Список исключений для Git
├── docker-compose.yml                      # Конфигурация сервисов инфраструктуры
├── README.md                               # Документация проекта
└── requirements.txt                        # Зависимости Python
```

---

## 🚀 Быстрый старт

### 1. Клонирование репозитория и настройка окружения
```bash
git clone https://github.com/Spa-rrow7/finguard-fraud-monitoring.git
cd finguard-fraud-monitoring

cp .env.example .env
python -m venv .venv
source .venv/bin/activate  # Для Windows: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Запуск инфраструктуры в Docker
```bash
docker-compose up -d
```

### 3. Генерация данных и загрузка в хранилища
```bash
# 1. Генерация данных и загрузка справочников в PostgreSQL
python scripts/generator.py
python scripts/load_to_postgres.py

# 2. Создание топиков Kafka и запуск стриминга событий
python scripts/create_topics.py
python scripts/producer.py
```

### 4. Расчёт поведенческого профиля (PySpark) и запуск Airflow
1. **PySpark:** выполните ноутбук `notebooks/PySpark.ipynb` для расчёта 21 признака, `risk_score` и выгрузки витрин в ClickHouse и Selectel S3.
2. **Airflow (`http://localhost:8080`):** настройте подключения `clickhouse_fingard` и `postgres_fingard` и активируйте DAG-и `fingard_fraud_rules` и `fingard_daily_risk_pipeline`.
3. **Grafana (`http://localhost:3000`):** откройте папку **FinGuard** (логин/пароль по умолчанию: `admin` / `admin`) для работы с дашбордами **Antifraud Overview** и **Client 360**.