CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id SERIAL PRIMARY KEY,       -- Auto-incrementing primary key
    account_id INTEGER,                      -- Account ID, either 11111 or 22222
    transaction_amount FLOAT,               -- Transaction amount
    transaction_time TIMESTAMP,         -- Timestamp of the transaction
    location VARCHAR,                        -- Location of the transaction
    transaction_method VARCHAR,              -- Payment method (Credit Card, Bank Transfer, etc.)
    account_age INTEGER,                     -- account age in days
    transaction_hour INTEGER,                -- Hour of transaction
    user_transactions_last_24h INTEGER,       -- transaction in last 24 hours
    is_fraud BOOLEAN                         -- Indicator of whether the transaction is fraudulent
);

SELECT create_hypertable('transactions', 'transaction_time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS account_details (
    account_id INTEGER PRIMARY KEY,   -- Unique account ID
    signup_time TIMESTAMP             -- Signup time for the account
);

CREATE INDEX IF NOT EXISTS idx_transactions_time
ON transactions (transaction_time DESC);

CREATE INDEX IF NOT EXISTS idx_transactions_fraud_time
ON transactions (is_fraud, transaction_time DESC);

CREATE INDEX IF NOT EXISTS idx_transactions_location
ON transactions (location);

INSERT INTO account_details (account_id, signup_time)
VALUES
(11111, TIMESTAMP '2022-09-18 14:35:22'),  -- Example random date 2 years ago
(22222, TIMESTAMP '2021-08-05 09:15:37')   -- Another random date 3 years ago
ON CONFLICT (account_id) DO NOTHING;
