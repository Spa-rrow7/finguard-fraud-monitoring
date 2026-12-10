import json, time
import pandas as pd
from confluent_kafka import Producer

# Конфигурация продюсера
conf = {
    "bootstrap.servers": "localhost:29092",
    'client.id': 'transactions-producer',
    'queue.buffering.max.messages': 100000,
    'linger.ms': 10,
}

producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
def stream_transactions():
    print("Starting streaming transactions")
    df = pd.read_csv("../data/transactions.csv")

    df = df.sort_values(by="event_datetime")

    topic = "transactions.events"
    print(f"Начинаем отправку {len(df)} транзакций в топик {topic}...")

    start_time = time.time()

    for index, row in df.iterrows():
        event = row.to_dict()

        producer.produce(topic,
                         key=event["client_id"],
                         value=json.dumps(event),
                         callback=delivery_report
                         )

        # Раз в 10000 сообщений вызываем poll() для обработки колбэков и разгрузки буфера
        if index % 10000 == 0:
            producer.poll(0)
            print(f"Отправлено: {index} / {len(df)}")

        # Ждем, пока все сообщения уйдут в брокер
    producer.flush()
    elapsed = time.time() - start_time
    print(f"Готово! Все транзакции отправлены за {elapsed:.1f} сек.")


if __name__ == "__main__":
    stream_transactions()