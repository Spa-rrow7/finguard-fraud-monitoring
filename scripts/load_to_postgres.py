import os
import csv
import time
from io import StringIO
from pathlib import Path
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
DATA_DIR = PROJECT_ROOT / "data"

# Явно грузим .env из корня проекта
load_dotenv(PROJECT_ROOT / ".env")

DB_USER = os.getenv("DB_USER")
DB_PASS = os.getenv("DB_PASS")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME")

if not all([DB_USER, DB_PASS, DB_NAME]):
    raise ValueError("Ошибка: не заданы обязательные переменные окружения (DB_USER, DB_PASS, DB_NAME)")

engine = create_engine(f"postgresql+psycopg://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}")

tables = [
    "clients",
    "merchants",
    "accounts",
    "devices",
    "cards"
]


def psql_insert_copy(table, conn, keys, data_iter):
    """Быстрая вставка данных через PostgreSQL COPY"""
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        s_buf = StringIO()
        writer = csv.writer(s_buf)
        writer.writerows(data_iter)
        s_buf.seek(0)

        columns = ', '.join([f'"{k}"' for k in keys])
        sql = f'COPY "{table.name}" ({columns}) FROM STDIN WITH (FORMAT CSV)'

        with cur.copy(sql) as copy:
            copy.write(s_buf.read())


def load_data():
    print(f"Начинаем загрузку данных в PostgreSQL из {DATA_DIR}...")

    for table in tables:
        file_path = DATA_DIR / f"{table}.csv"
        print(f"Загрузка таблицы: {table}...")
        start_time = time.time()

        try:
            df = pd.read_csv(file_path)
        except FileNotFoundError:
            print(f"Файл {file_path} не найден! Пропускаем.")
            continue

        try:
            df.to_sql(
                name=table,
                con=engine,
                if_exists='append',
                index=False,
                method=psql_insert_copy
            )
            elapsed = time.time() - start_time
            print(f"Таблица {table} успешно загружена ({len(df)} строк) за {elapsed:.2f} сек.\n")
        except Exception as e:
            error_msg = e.orig if hasattr(e, 'orig') else e
            print(f"Ошибка при загрузке таблицы '{table}':\n{error_msg}\n")
            break

    print("Работа скрипта завершена.")


if __name__ == "__main__":
    load_data()
