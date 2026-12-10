import json
from confluent_kafka import Producer

conf = {'bootstrap.servers': 'localhost:29092'}
producer = Producer(conf)

bad_transactions = [
    # 1. Неправильный формат суммы (с запятой и пробелом)
    {"transaction_id": "bad-01", "client_id": "client-00001", "card_id": "card-00001", "merchant_id": "merchant-0001", "amount": "48 990,00", "currency": "RUB", "transaction_type": "purchase", "country": "RU", "city": "Москва", "device_id": "device-00001", "event_datetime": "2026-09-21T22:46:13Z", "status": "approved"},
    # 2. Отрицательная сумма
    {"transaction_id": "bad-02", "client_id": "client-00001", "card_id": "card-00001", "merchant_id": "merchant-0001", "amount": "-100.00", "currency": "RUB", "transaction_type": "purchase", "country": "RU", "city": "Москва", "device_id": "device-00001", "event_datetime": "2026-09-21T22:46:13Z", "status": "approved"},
    # 3. Неизвестная валюта
    {"transaction_id": "bad-03", "client_id": "client-00001", "card_id": "card-00001", "merchant_id": "merchant-0001", "amount": "100.00", "currency": "XXX", "transaction_type": "purchase", "country": "RU", "city": "Москва", "device_id": "device-00001", "event_datetime": "2026-09-21T22:46:13Z", "status": "approved"},
    # 4. Хорошая транзакция (должна пройти)
    {"transaction_id": "good-01", "client_id": "client-00001", "card_id": "card-00001", "merchant_id": "merchant-0001", "amount": "100.00", "currency": "RUB", "transaction_type": "purchase", "country": "RU", "city": "Москва", "device_id": "device-00001", "event_datetime": "2026-09-21T22:46:13Z", "status": "approved"}
]

for tx in bad_transactions:
    producer.produce("transactions.events", key=tx["client_id"], value=json.dumps(tx))
producer.flush()
print("Отправлено 4 тестовые транзакции.")