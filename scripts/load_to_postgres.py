import os
import csv
import time
from io import StringIO
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

load_dotenv()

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
    print("Начинаем загрузку данных в PostgreSQL...")

    for table in tables:
        print(f"Загрузка таблицы: {table}...")
        start_time = time.time()

        try:
            df = pd.read_csv(f"../data/{table}.csv")
        except FileNotFoundError:
            print(f"Файл {table}.csv не найден! Пропускаем.")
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
