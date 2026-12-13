import os
import json
import time
from pathlib import Path
import pandas as pd
from confluent_kafka import Producer
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
DATA_DIR = PROJECT_ROOT / "data"

load_dotenv(PROJECT_ROOT / ".env")

conf = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
    "client.id": "transactions-producer",
    "queue.buffering.max.messages": 100000,
    "linger.ms": 10,
}

producer = Producer(conf)


def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")


def stream_transactions():
    file_path = DATA_DIR / "transactions.csv"
    if not file_path.exists():
        raise FileNotFoundError(f"Файл {file_path} не найден! Сначала запустите generator.py.")

    print(f"Чтение данных из {file_path}...")
    df = pd.read_csv(file_path)
    df = df.sort_values(by="event_datetime").reset_index(drop=True)

    topic = "transactions.events"
    print(f"Начинаем отправку {len(df)} транзакций в топик {topic}...")

    start_time = time.time()

    for index, row in df.iterrows():
        event = row.to_dict()

        while True:
            try:
                producer.produce(
                    topic,
                    key=str(event["client_id"]),
                    value=json.dumps(event),
                    callback=delivery_report
                )
                break
            except BufferError:
                producer.poll(0.1)

        if index % 10000 == 0:
            producer.poll(0)
            print(f"Отправлено: {index} / {len(df)}")

    producer.flush()
    elapsed = time.time() - start_time
    print(f"Готово! Все {len(df)} транзакций отправлены за {elapsed:.1f} сек.")


if __name__ == "__main__":
    stream_transactions()
