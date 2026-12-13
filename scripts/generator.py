import random
import uuid
from datetime import datetime, timedelta
import pandas as pd
from faker import Faker
try:
    from scripts.config import *
except ModuleNotFoundError:
    from config import *

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent


DATA_DIR = BASE_DIR.parent / "data"

DATA_DIR.mkdir(parents=True, exist_ok=True)

fake = Faker('ru_RU')
random.seed(42)


def generate_master_data():
    print("Генерация мастер-данных...")

    # 1. Clients (Гарантированно уникальные ID)
    clients = []
    for i in range(NUM_CLIENTS):
        c_id = f"client-{i:05d}"
        clients.append({
            "client_id": c_id,
            "created_at": fake.date_between(start_date='-3y', end_date='today'),
            "country": "RU",
            "city": random.choice(CITIES_RU),
            "risk_level": random.choices(["standard", "high", "low"], weights=[0.8, 0.1, 0.1])[0],
            "kyc_status": random.choices(["verified", "pending", "rejected"], weights=[0.9, 0.08, 0.02])[0]
        })
    df_clients = pd.DataFrame(clients)

    # 2. Accounts (Гарантируем каждому клиенту минимум 1 аккаунт)
    accounts = []
    # Сначала по одному на клиента
    for i, client_id in enumerate(df_clients["client_id"]):
        accounts.append({
            "account_id": f"acc-{i:06d}",
            "client_id": client_id,
            "account_type": random.choice(["checking", "savings"]),
            "currency": "RUB",
            "status": "active",
            "opened_at": fake.date_between(start_date='-3y', end_date='today')
        })

    # Добиваем остаток до 12000
    for i in range(NUM_CLIENTS, NUM_ACCOUNTS):
        accounts.append({
            "account_id": f"acc-{i:06d}",
            "client_id": random.choice(df_clients["client_id"]),
            "account_type": random.choice(["checking", "savings"]),
            "currency": "RUB",
            "status": "active",
            "opened_at": fake.date_between(start_date='-3y', end_date='today')
        })
    df_accounts = pd.DataFrame(accounts)

    # 3. Cards
    cards = []
    for i in range(NUM_CARDS):
        client_id = random.choice(df_clients["client_id"])
        client_accs = df_accounts[df_accounts["client_id"] == client_id]["account_id"].tolist()
        acc_id = random.choice(client_accs)

        issue_date = fake.date_between(start_date='-3y', end_date='today')
        expire_date = issue_date + timedelta(days=365 * 4)

        cards.append({
            "card_id": f"card-{i:05d}",
            "account_id": acc_id,
            "client_id": client_id,
            "card_type": random.choice(["virtual", "physical"]),
            "payment_system": random.choice(PAYMENT_SYSTEMS),
            "status": random.choices(["active", "blocked"], weights=[0.95, 0.05])[0],
            "issued_at": issue_date,
            "expires_at": expire_date
        })
    df_cards = pd.DataFrame(cards)

    # 4. Devices
    devices = []
    for i in range(NUM_DEVICES):
        devices.append({
            "device_id": f"device-{i:05d}",
            "client_id": random.choice(df_clients["client_id"]),
            "device_type": random.choice(["mobile", "desktop"]),
            "os": random.choice(["iOS", "Android", "Windows", "macOS"]),
            "trusted": random.choices([True, False], weights=[0.8, 0.2])[0],
            "first_seen_at": fake.date_time_between(start_date='-2y', end_date='now').strftime('%Y-%m-%dT%H:%M:%SZ')
        })
    df_devices = pd.DataFrame(devices)

    # 5. Merchants
    merchants = []
    for i in range(NUM_MERCHANTS):
        merchants.append({
            "merchant_id": f"merchant-{i:04d}",
            "name": fake.company(),
            "category": random.choice(["retail", "food", "entertainment", "transfer", "cashout"]),
            "country": "RU"
        })
    df_merchants = pd.DataFrame(merchants)

    # Сохраняем
    df_clients.to_csv(DATA_DIR / "clients.csv", index=False)
    df_accounts.to_csv(DATA_DIR / "accounts.csv", index=False)
    df_cards.to_csv(DATA_DIR / "cards.csv", index=False)
    df_devices.to_csv(DATA_DIR / "devices.csv", index=False)
    df_merchants.to_csv(DATA_DIR / "merchants.csv", index=False)

    return df_clients, df_cards, df_devices, df_merchants


def generate_client_profiles(df_clients, df_cards, df_devices):
    """Создаем поведенческие профили для каждого клиента (Часть II)"""
    print("Генерация поведенческих профилей...")
    profiles = {}

    for _, row in df_clients.iterrows():
        c_id = row["client_id"]

        # Выбираем карту и устройство клиента
        client_cards = df_cards[df_cards["client_id"] == c_id]["card_id"].tolist()
        client_devices = df_devices[df_devices["client_id"] == c_id]["device_id"].tolist()

        if not client_cards or not client_devices:
            continue

        base_amount = random.randint(500, 5000)  # Обычный чек

        profiles[c_id] = {
            "client_id": c_id,
            "avg_transaction_amount": base_amount,
            "usual_countries": ["RU"],
            "usual_cities": [row["city"]],
            "usual_hours": [8, 23],  # Бодрствует днем
            "usual_devices": client_devices[:1],  # Обычно 1 устройство
            "usual_cards": client_cards,
            "transactions_per_day": random.randint(2, 10),
            "is_target_for_fraud": False  # Флаг для генератора (в Kafka не пойдет!)
        }

    return profiles


def generate_transactions(df_cards, df_devices, df_merchants, profiles):
    print(f"Генерация {NUM_TRANSACTIONS} транзакций...")

    transactions = []
    base_time = datetime.now() - timedelta(days=30)  # Данные за последний месяц

    # Выбираем 10 клиентов, которых "взломают" (для Части X)
    target_clients = random.sample(list(profiles.keys()), 10)
    for c_id in target_clients:
        profiles[c_id]["is_target_for_fraud"] = True

    fraud_events_left = int(NUM_TRANSACTIONS * FRAUD_PERCENTAGE)

    for i in range(NUM_TRANSACTIONS):
        # Определяем, какая это транзакция
        if fraud_events_left > 0 and random.random() < FRAUD_PERCENTAGE:
            # Это аномалия!
            c_id = random.choice(target_clients)
            profile = profiles[c_id]

            # Симулируем разные паттерны (в реальности тут была бы логика сценариев)
            is_fraud = True
            fraud_events_left -= 1

            # Базовые поля для аномалии
            amount = profile["avg_transaction_amount"] * random.uniform(10, 30)
            country = random.choice(["TR", "AE"])
            city = CITIES_FOREIGN.get(country, ["Unknown"])[0]
            device_id = f"device-{str(uuid.uuid4().int)[:5]}"  # Новое устройство
            tx_type = random.choice(["purchase", "transfer"])

        else:
            # Обычная транзакция
            c_id = random.choice(list(profiles.keys()))
            profile = profiles[c_id]
            is_fraud = False

            amount = profile["avg_transaction_amount"] * random.uniform(0.5, 2.0)
            country = "RU"
            city = profile["usual_cities"][0]
            device_id = profile["usual_devices"][0]
            tx_type = "purchase"

        card_id = random.choice(profile["usual_cards"])
        merchant_id = random.choice(df_merchants["merchant_id"])

        # Время операции
        random_seconds = random.randint(0, 30 * 24 * 3600)
        event_time = base_time + timedelta(seconds=random_seconds)

        # Для аномалий делаем ночное время или кластеризацию (упрощенно)
        if is_fraud:
            event_time = event_time.replace(hour=random.randint(22, 23))

        tx_id = f"tx-{str(uuid.uuid4().int)[:7]}"

        transactions.append({
            "transaction_id": tx_id,
            "client_id": c_id,
            "card_id": card_id,
            "merchant_id": merchant_id,
            "amount": f"{amount:.2f}",  # ВАЖНО: строка, как требует задание
            "currency": "RUB",
            "transaction_type": tx_type,
            "country": country,
            "city": city,
            "device_id": device_id,
            "event_datetime": event_time.strftime('%Y-%m-%dT%H:%M:%SZ'),
            "status": random.choices(["approved", "declined"], weights=[0.95, 0.05])[0]
        })

    df_transactions = pd.DataFrame(transactions)
    # Сортируем по времени, чтобы имитировать поток
    df_transactions = df_transactions.sort_values(by="event_datetime")
    df_transactions.to_csv(DATA_DIR / "transactions.csv", index=False)
    print("Транзакции сохранены в transactions.csv")

    # Сохраняем список 10 клиентов для расследования
    with open(DATA_DIR / "investigation_targets.txt", "w") as f:
        for c in target_clients:
            f.write(f"{c}\n")
    print(f"Список 10 подозрительных клиентов сохранен в investigation_targets.txt")


if __name__ == "__main__":
    # Запускаем пайплайн
    clients, cards, devices, merchants = generate_master_data()
    profiles = generate_client_profiles(clients, cards, devices)
    generate_transactions(cards, devices, merchants, profiles)