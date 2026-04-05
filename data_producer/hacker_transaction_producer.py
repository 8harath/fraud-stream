import json
import os
import random
import time
from datetime import datetime

import numpy as np
from kafka import KafkaProducer

ACCOUNT_IDS = [11111, 22222]
LOCATIONS = ["USA", "Canada", "UK", "Germany", "France", "India", "China"]
TRANSACTION_METHODS = ["CreditCard", "BankTransfer", "PayPal", "Cryptocurrency"]


class TransactionProducer:
    def __init__(self, brokers, topic, interval_seconds=1.0):
        self.producer = KafkaProducer(
            bootstrap_servers=brokers,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks="all",
            retries=5,
        )
        self.topic = topic
        self.interval_seconds = interval_seconds

    def build_transaction(self):
        return {
            "account_id": random.choice(ACCOUNT_IDS),
            "transaction_amount": round(np.random.uniform(950, 1500), 2),
            "transaction_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "location": random.choice(LOCATIONS),
            "transaction_method": random.choice(TRANSACTION_METHODS),
            "user_transactions_last_24h": int(np.random.randint(7, 10)),
        }

    def produce_transactions(self):
        while True:
            transaction = self.build_transaction()
            self.producer.send(self.topic, value=transaction).get(timeout=10)
            print(f"Produced: {transaction}")
            time.sleep(self.interval_seconds)


if __name__ == "__main__":
    brokers = os.getenv("KAFKA_BROKERS", "broker:29092").split(",")
    topic = os.getenv("KAFKA_TOPIC", "raw_transactions")
    interval_seconds = float(os.getenv("PRODUCER_INTERVAL_SECONDS", "1"))

    TransactionProducer(brokers, topic, interval_seconds).produce_transactions()
