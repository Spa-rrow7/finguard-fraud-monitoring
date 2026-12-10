from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook
import os

SQL_FILE_PATH = "/opt/airflow/sql/fraud_rules.sql"

default_args = {
    'owner': 'fingard',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


@dag(
    dag_id='fingard_fraud_rules',
    default_args=default_args,
    schedule_interval=timedelta(minutes=5),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['fingard', 'fraud'],
)
def fraud_rules_pipeline():
    @task
    def execute_fraud_rules():
        # 1. Читаем файл
        if not os.path.exists(SQL_FILE_PATH):
            raise FileNotFoundError(f"SQL file not found at: {SQL_FILE_PATH}")

        with open(SQL_FILE_PATH, 'r', encoding='utf-8') as f:
            sql_content = f.read()

        # 2. Подключаемся к ClickHouse через Hook плагина
        hook = ClickHouseHook(clickhouse_conn_id='clickhouse_fingard')

        # 3. Убираем однострочные комментарии и разбиваем файл по ';'
        clean_lines = [
            line for line in sql_content.splitlines()
            if not line.strip().startswith('--')
        ]
        clean_sql = '\n'.join(clean_lines)
        queries = [q.strip() for q in clean_sql.split(';') if q.strip()]

        # 4. Выполняем каждый запрос по очереди один раз
        for i, query in enumerate(queries):
            print(f"Выполняем запрос {i + 1} из {len(queries)}...")
            hook.execute(query, settings={'max_result_rows': 0})

    execute_fraud_rules()


fraud_rules_pipeline()