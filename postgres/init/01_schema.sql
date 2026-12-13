CREATE DATABASE airflow;

-- 1. Таблица клиентов
CREATE TABLE IF NOT EXISTS clients (
    client_id VARCHAR(50) PRIMARY KEY,
    created_at DATE NOT NULL,
    country VARCHAR(2) NOT NULL,
    city VARCHAR(100) NOT NULL,
    risk_level VARCHAR(20) CHECK (risk_level IN ('standard', 'high', 'low')),
    kyc_status VARCHAR(20) CHECK (kyc_status IN ('verified', 'pending', 'rejected'))
);

-- 2. Таблица аккаунтов
CREATE TABLE IF NOT EXISTS accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    client_id VARCHAR(50) NOT NULL,
    account_type VARCHAR(20) CHECK (account_type IN ('checking', 'savings')),
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    opened_at DATE NOT NULL,
    CONSTRAINT fk_account_client FOREIGN KEY (client_id)
        REFERENCES clients(client_id) ON DELETE CASCADE
);

-- 3. Таблица карт
CREATE TABLE IF NOT EXISTS cards (
    card_id VARCHAR(50) PRIMARY KEY,
    account_id VARCHAR(50) NOT NULL,
    client_id VARCHAR(50) NOT NULL,
    card_type VARCHAR(20) CHECK (card_type IN ('virtual', 'physical')),
    payment_system VARCHAR(20) NOT NULL,
    status VARCHAR(20) NOT NULL,
    issued_at DATE NOT NULL,
    expires_at DATE NOT NULL,
    CONSTRAINT fk_card_account FOREIGN KEY (account_id)
        REFERENCES accounts(account_id) ON DELETE CASCADE,
    CONSTRAINT fk_card_client FOREIGN KEY (client_id)
        REFERENCES clients(client_id) ON DELETE CASCADE,
    CONSTRAINT chk_card_dates CHECK (expires_at > issued_at)
);

-- 4. Таблица устройств
CREATE TABLE IF NOT EXISTS devices (
    device_id VARCHAR(50) PRIMARY KEY,
    client_id VARCHAR(50) NOT NULL,
    device_type VARCHAR(20) NOT NULL,
    os VARCHAR(20) NOT NULL,
    trusted BOOLEAN DEFAULT FALSE,
    first_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT fk_device_client FOREIGN KEY (client_id)
        REFERENCES clients(client_id) ON DELETE CASCADE
);

-- 5. Таблица мерчантов
CREATE TABLE IF NOT EXISTS merchants (
    merchant_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    category VARCHAR(50) NOT NULL,
    country VARCHAR(2) NOT NULL
);


-- ИНДЕКСЫ (для ускорения запросов)
CREATE INDEX IF NOT EXISTS idx_accounts_client_id ON accounts(client_id);
CREATE INDEX IF NOT EXISTS idx_cards_client_id ON cards(client_id);
CREATE INDEX IF NOT EXISTS idx_cards_account_id ON cards(account_id);
CREATE INDEX IF NOT EXISTS idx_cards_status ON cards(status);
CREATE INDEX IF NOT EXISTS idx_devices_client_id ON devices(client_id);
CREATE INDEX IF NOT EXISTS idx_clients_kyc_status ON clients(kyc_status);


-- ОТДЕЛЬНОЕ ЗАДАНИЕ: Запрос для поиска
-- "Активные карты клиентов с неподтвержденным KYC"

-- Этот запрос вернет список карт, которые сейчас активны,
-- но их владельцы еще не прошли KYC (kyc_status != 'verified').

SELECT
    c.card_id,
    c.client_id,
    cl.kyc_status,
    c.payment_system,
    c.status
FROM cards c
JOIN clients cl ON c.client_id = cl.client_id
WHERE c.status = 'active'
  AND cl.kyc_status != 'verified';