from pathlib import Path
import pickle

import pandas as pd
from imblearn.over_sampling import SMOTE
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import train_test_split

DATASET_PATH = Path("synthetic_fraud_data.csv")
MODEL_PATH = Path("fraud_detection_model.pkl")


def main():
    data = pd.read_csv(DATASET_PATH)

    X = data.drop("is_fraud", axis=1)
    y = data["is_fraud"]

    smote = SMOTE(random_state=42)
    X_resampled, y_resampled = smote.fit_resample(X, y)

    X_train, X_test, y_train, y_test = train_test_split(
        X_resampled, y_resampled, test_size=0.2, random_state=42
    )

    model = RandomForestClassifier(n_estimators=100, random_state=42)
    model.fit(X_train, y_train)

    y_pred = model.predict(X_test)
    y_score = model.predict_proba(X_test)[:, 1]

    print(classification_report(y_test, y_pred))
    print(f"ROC AUC Score: {roc_auc_score(y_test, y_score):.4f}")

    with MODEL_PATH.open("wb") as model_file:
        pickle.dump(model, model_file)

    print(f"Model saved as {MODEL_PATH}")


if __name__ == "__main__":
    main()
