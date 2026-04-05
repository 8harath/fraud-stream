from pathlib import Path

import numpy as np
import pandas as pd

DATASET_PATH = Path("synthetic_fraud_data.csv")


def main():
    np.random.seed(42)
    num_samples = 10000

    data = pd.DataFrame(
        {
            "transaction_amount": np.random.uniform(1, 1000, num_samples),
            "transaction_hour": np.random.randint(0, 24, num_samples),
            "account_age": np.random.randint(1, 3650, num_samples),
            "user_transactions_last_24h": np.random.randint(0, 5, num_samples),
        }
    )

    fraud_indices = np.random.choice(num_samples, size=int(0.02 * num_samples), replace=False)
    data["is_fraud"] = 0
    data.loc[fraud_indices, "is_fraud"] = 1

    data.loc[fraud_indices, "transaction_amount"] = np.random.uniform(500, 1000, len(fraud_indices))
    data.loc[fraud_indices, "user_transactions_last_24h"] = np.random.randint(5, 10, len(fraud_indices))
    data.loc[fraud_indices, "account_age"] = np.random.randint(1, 30, len(fraud_indices))

    print(data.head())
    data.to_csv(DATASET_PATH, index=False)
    print(f"Synthetic data saved to {DATASET_PATH}")


if __name__ == "__main__":
    main()
