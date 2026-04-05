import os
import pickle
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    broadcast,
    col,
    current_date,
    datediff,
    from_json,
    hour,
    to_timestamp,
    udf,
)
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "raw_transactions")
DB_HOST = os.getenv("DB_HOST", "timescaledb")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "fraud_detection")
DB_USER = os.getenv("DB_USER", "user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")
DB_DRIVER = "org.postgresql.Driver"
ACCOUNT_DETAILS_TABLE = "account_details"
TRANSACTIONS_TABLE = "transactions"
CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "/opt/spark-checkpoints/fraud-detector")
ACCOUNT_DETAILS_RETRY_COUNT = int(os.getenv("ACCOUNT_DETAILS_RETRY_COUNT", "24"))
ACCOUNT_DETAILS_RETRY_DELAY_SECONDS = int(os.getenv("ACCOUNT_DETAILS_RETRY_DELAY_SECONDS", "5"))
MODEL_PATH = Path(os.getenv("MODEL_PATH", str(Path(__file__).with_name("fraud_detection_model.pkl"))))
OUTPUT_COLUMNS = [
    "account_id",
    "transaction_amount",
    "transaction_time",
    "location",
    "transaction_method",
    "account_age",
    "transaction_hour",
    "user_transactions_last_24h",
    "is_fraud",
]

SCHEMA = StructType(
    [
        StructField("account_id", IntegerType(), True),
        StructField("transaction_amount", DoubleType(), True),
        StructField("transaction_time", StringType(), True),
        StructField("location", StringType(), True),
        StructField("transaction_method", StringType(), True),
        StructField("user_transactions_last_24h", IntegerType(), True),
    ]
)


def get_jdbc_options(dbtable):
    return {
        "url": f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}",
        "driver": DB_DRIVER,
        "user": DB_USER,
        "password": DB_PASSWORD,
        "dbtable": dbtable,
    }


spark = SparkSession.builder.appName("KafkaFraudDetection").getOrCreate()
spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

with MODEL_PATH.open("rb") as model_file:
    model = pickle.load(model_file)

model_broadcast = spark.sparkContext.broadcast(model)


@udf(BooleanType())
def detect_fraud_udf(transaction_amount, transaction_hour, account_age, user_transactions_last_24h):
    if None in (transaction_amount, transaction_hour, account_age, user_transactions_last_24h):
        return False

    transaction_df = pd.DataFrame(
        [
            {
                "transaction_amount": float(transaction_amount),
                "transaction_hour": int(transaction_hour),
                "account_age": int(account_age),
                "user_transactions_last_24h": int(user_transactions_last_24h),
            }
        ]
    )
    return bool(model_broadcast.value.predict(transaction_df)[0])


def load_account_details_with_retry():
    last_error = None
    options = get_jdbc_options(ACCOUNT_DETAILS_TABLE)

    for attempt in range(1, ACCOUNT_DETAILS_RETRY_COUNT + 1):
        try:
            return (
                spark.read.format("jdbc")
                .option("url", options["url"])
                .option("dbtable", options["dbtable"])
                .option("user", options["user"])
                .option("password", options["password"])
                .option("driver", options["driver"])
                .load()
            )
        except Exception as exc:  # pragma: no cover - runtime retry path
            last_error = exc
            print(
                f"Attempt {attempt}/{ACCOUNT_DETAILS_RETRY_COUNT} to load account details failed. "
                f"Retrying in {ACCOUNT_DETAILS_RETRY_DELAY_SECONDS} seconds."
            )
            time.sleep(ACCOUNT_DETAILS_RETRY_DELAY_SECONDS)

    raise RuntimeError("Unable to load account details from TimescaleDB after multiple retries.") from last_error


transaction_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

transaction_df = (
    transaction_stream.selectExpr("CAST(value AS STRING)")
    .select(from_json(col("value"), SCHEMA).alias("transaction_data"))
    .filter(col("transaction_data").isNotNull())
    .select("transaction_data.*")
    .withColumn("transaction_time", to_timestamp(col("transaction_time"), "yyyy-MM-dd HH:mm:ss"))
    .dropna(
        subset=[
            "account_id",
            "transaction_amount",
            "transaction_time",
            "location",
            "transaction_method",
            "user_transactions_last_24h",
        ]
    )
)

account_details_df = load_account_details_with_retry().cache()

joined_df = (
    transaction_df.join(broadcast(account_details_df), "account_id", "inner")
    .withColumn("account_age", datediff(current_date(), col("signup_time").cast("date")))
    .withColumn("transaction_hour", hour("transaction_time"))
    .withColumn(
        "is_fraud",
        detect_fraud_udf(
            col("transaction_amount"),
            col("transaction_hour"),
            col("account_age"),
            col("user_transactions_last_24h"),
        ),
    )
)


def write_to_db(batch_df, batch_id):
    del batch_id

    if batch_df.rdd.isEmpty():
        return

    options = get_jdbc_options(TRANSACTIONS_TABLE)
    cleaned_batch_df = batch_df.select(*OUTPUT_COLUMNS)
    (
        cleaned_batch_df.write.format("jdbc")
        .option("url", options["url"])
        .option("dbtable", options["dbtable"])
        .option("user", options["user"])
        .option("password", options["password"])
        .option("driver", options["driver"])
        .mode("append")
        .save()
    )


(
    joined_df.writeStream.foreachBatch(write_to_db)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .start()
    .awaitTermination()
)
