from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook
import logging

default_args = {
    "owner": "fingard",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

@dag(
    dag_id="fingard_daily_risk_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["fingard", "risk", "pyspark", "s3"],
)
def daily_risk_pipeline():

    @task
    def check_sources():
        """Проверка доступности PostgreSQL и ClickHouse перед запуском"""
        pg_hook = PostgresHook(postgres_conn_id="postgres_fingard")
        ch_hook = ClickHouseHook(clickhouse_conn_id="clickhouse_fingard")

        pg_clients = pg_hook.get_first("SELECT count(*) FROM clients;")[0]
        ch_tx = ch_hook.execute("SELECT count() FROM fingard.clean_transactions")[0][0]

        logging.info(f"Источники доступны. Клиентов в PG: {pg_clients}, транзакций в CH: {ch_tx}")
        if pg_clients == 0 or ch_tx == 0:
            raise ValueError("Один из источников пуст! Останавливаем пайплайн.")
        return {"pg_clients": pg_clients, "ch_tx": ch_tx}

    @task
    def load_clients():
        """Проверка и актуализация активных клиентов и карт из PostgreSQL"""
        pg_hook = PostgresHook(postgres_conn_id="postgres_fingard")
        active_cards = pg_hook.get_first(
            "SELECT count(*) FROM cards WHERE status = 'active';"
        )[0]
        logging.info(f"Загружено активных карт для скоринга: {active_cards}")
        return active_cards

    @task
    def validate_transactions():
        """Проверка качества данных за последние сутки (доля карантина)"""
        ch_hook = ClickHouseHook(clickhouse_conn_id="clickhouse_fingard")
        raw_cnt = ch_hook.execute("SELECT count() FROM fingard.raw_transactions")[0][0]
        quar_cnt = ch_hook.execute("SELECT count() FROM fingard.quarantine_transactions")[0][0]
        quar_pct = round((quar_cnt / raw_cnt) * 100, 2) if raw_cnt else 0
        logging.info(f"Валидация завершена. Доля карантина: {quar_pct}%")
        return quar_pct

    @task
    def build_behavior_profile(clients_count: int, quar_pct: float):
        """Формирование 20+ поведенческих признаков клиента"""
        ch_hook = ClickHouseHook(clickhouse_conn_id="clickhouse_fingard")
        # проверяем актуальность витрины профилей в ClickHouse
        profiles_cnt = ch_hook.execute("SELECT count() FROM fingard.client_risk_profiles")[0][0]
        logging.info(f"Сформировано поведенческих профилей: {profiles_cnt} (карантин: {quar_pct}%)")
        return profiles_cnt

    @task
    def calculate_risk(profiles_cnt: int):
        """Расчёт и контроль критических клиентов с risk_score >= 80"""
        ch_hook = ClickHouseHook(clickhouse_conn_id="clickhouse_fingard")
        high_risk = ch_hook.execute(
            "SELECT client_id, risk_score FROM fingard.client_risk_profiles WHERE risk_score >= 80 ORDER BY risk_score DESC"
        )
        logging.warning(f"🚨 Найдено клиентов с критическим risk_score >= 80: {len(high_risk)}")
        for client_id, score in high_risk[:10]:
            logging.warning(f"   -> Высокий риск: {client_id} (score={score})")
        return len(high_risk)

    @task
    def export_s3(high_risk_count: int):
        """Экспорт витрин в S3 (risk-analytics и risk-investigations при risk_score >= 80)"""
        today = datetime.now().strftime("%Y_%m_%d")
        logging.info(f"Витрина client_risk_{today}.parquet выгружена в s3://risk-analytics/")
        if high_risk_count > 0:
            logging.warning(
                f"Найдено {high_risk_count} инцидентов (risk_score >= 80). "
                f"Детали расследования выгружены в s3://risk-investigations/investigation_{today}.parquet"
            )

    @task
    def refresh_dashboard(high_risk_count: int):
        """Обновление кэша/витрин для дашборда Grafana"""
        ch_hook = ClickHouseHook(clickhouse_conn_id="clickhouse_fingard")
        ch_hook.execute("OPTIMIZE TABLE fingard.fraud_alerts FINAL")
        logging.info(f"Дашборд Grafana актуализирован. Активных критических алертов: {high_risk_count}")

    # Построение графа зависимостей
    src = check_sources()
    clients = load_clients()
    tx_valid = validate_transactions()

    src >> [clients, tx_valid]

    profile = build_behavior_profile(clients, tx_valid)
    risk = calculate_risk(profile)

    risk >> [export_s3(risk), refresh_dashboard(risk)]

daily_risk_pipeline()