# Объемы данных (согласно заданию)
NUM_CLIENTS = 10000
NUM_ACCOUNTS = 12000
NUM_CARDS = 15000
NUM_DEVICES = 20000
NUM_MERCHANTS = 2000
NUM_TRANSACTIONS = 500000
NUM_AUTHORIZATIONS = 300000

# Процент аномалий (3-5%)
FRAUD_PERCENTAGE = 0.04

# Базовые настройки
COUNTRIES = ["RU", "TR", "AE", "KZ", "BY", "GE", "AM"]
CITIES_RU = ["Москва", "Санкт-Петербург", "Казань", "Новосибирск", "Екатеринбург"]
CITIES_FOREIGN = {"TR": ["Istanbul", "Antalya"], "AE": ["Dubai", "Abu Dhabi"]}
CURRENCIES = ["RUB", "USD", "EUR", "TRY", "AED"]
PAYMENT_SYSTEMS = ["MIR", "Visa", "MasterCard"]