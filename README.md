# Real-Time Fraud Detection with Spark Structured Streaming

This repository implements a finance-domain streaming analytics system that detects suspicious banking transactions in real time with Kafka, Apache Spark Structured Streaming, a scikit-learn model, TimescaleDB, and Grafana.

For university submission, use these assignment-oriented documents:

- [ASSIGNMENT_REPORT.md](ASSIGNMENT_REPORT.md)
- [SCREENSHOT_GUIDE.md](SCREENSHOT_GUIDE.md)
- [RUN_AND_SUBMIT_GUIDE.md](RUN_AND_SUBMIT_GUIDE.md)

## Project Summary

The selected Big Data tool in this repository is **Apache Spark Structured Streaming**. Kafka is used for ingestion, TimescaleDB stores processed events, and Grafana visualizes the results. The project simulates both normal and suspicious transactions, classifies them in a streaming pipeline, and exposes fraud metrics through a dashboard.

## Why This Qualifies as a Big Data Project

Big Data systems are typically characterized by high **volume**, **velocity**, and **variety**. This repository is primarily a **velocity-focused** pipeline:

- New transaction events are produced continuously by two Kafka producers.
- Spark consumes the stream incrementally and processes it as an unbounded dataset.
- Results are written into a database for near-real-time analytics and visualization.

In this ecosystem:

- **Kafka** handles event ingestion.
- **Spark Structured Streaming** performs the core streaming computation.
- **TimescaleDB** stores timestamped analytical records.
- **Grafana** presents operational metrics and fraud trends.

## Architecture and Data Flow

1. [`data_producer/normal_transaction_producer.py`](data_producer/normal_transaction_producer.py) generates normal transactions.
2. [`data_producer/hacker_transaction_producer.py`](data_producer/hacker_transaction_producer.py) generates suspicious transactions with higher amounts and higher transaction frequency.
3. Both producers publish JSON records to the Kafka topic `raw_transactions`.
4. [`data_processor/fraud_detector.py`](data_processor/fraud_detector.py) reads the Kafka stream with Spark Structured Streaming.
5. On startup, `spark-streaming-job` regenerates the training dataset and fraud model from [`model_build/`](model_build/) so that the runtime model is version-compatible with the container environment.
6. Spark joins the stream with account metadata from TimescaleDB, derives features, and applies the fraud model.
7. The streaming job writes the enriched results to the `transactions` table in TimescaleDB.
8. [`monitoring/grafana-dashboard/fraud_detection_dashboard.json`](monitoring/grafana-dashboard/fraud_detection_dashboard.json) queries the database and visualizes fraud indicators in Grafana.

## System Architecture Diagram

![Architecture Diagram](Fraud_alert_dig.gif)

## Repository Structure

```text
streaming_fraud_detection/
|-- ASSIGNMENT_REPORT.md
|-- RUN_AND_SUBMIT_GUIDE.md
|-- SCREENSHOT_GUIDE.md
|-- README.md
|-- docker-compose.yml
|-- data_producer/
|   |-- Dockerfile
|   |-- requirements.txt
|   |-- normal_transaction_producer.py
|   |-- hacker_transaction_producer.py
|   `-- wait-for-it.sh
|-- data_processor/
|   |-- Dockerfile.spark
|   |-- requirements.txt
|   |-- fraud_detection_model.pkl
|   `-- fraud_detector.py
|-- model_build/
|   |-- requirements.txt
|   |-- training_data_generation.py
|   |-- ml_model.py
|   `-- synthetic_fraud_data.csv
`-- monitoring/
    |-- init.sql
    `-- grafana-dashboard/
        |-- Dockerfile
        |-- datasource.yaml
        |-- dashboard-provider.yaml
        `-- fraud_detection_dashboard.json
```

## Installation and Setup

### Prerequisites

- Docker Desktop, or Docker Engine with the Compose plugin
- At least 8 GB RAM recommended for the full stack
- Python 3.9+ only if you want to retrain the model locally

If your system uses the legacy Compose CLI, replace `docker compose` with `docker-compose`.

For the cleanest final demo before capturing screenshots, first run:

```bash
docker compose down -v --remove-orphans
```

### Services Started by the Stack

| Service | Purpose | Default Port |
| --- | --- | --- |
| Zookeeper | Kafka coordination | `2181` |
| Kafka broker | Transaction ingestion | `9092` |
| Spark master | Spark cluster manager | `8080`, `7077` |
| Spark worker 1 | Additional worker | `8081` |
| Spark worker 2 | Additional worker | `8082` |
| Spark streaming job | Model generation and `spark-submit` driver container | none |
| TimescaleDB | Processed transaction storage | `5432` |
| Grafana | Dashboard UI | `3000` |

### One-Command Startup

```bash
docker compose up --build -d
```

On the first run, allow extra time for `spark-streaming-job` to regenerate the training dataset and fraud model before the streaming job starts.

### Verify That the Stack Started

```bash
docker compose ps
```

You should see containers for Kafka, the two producers, Spark master, two Spark workers, the Spark streaming job, TimescaleDB, and Grafana.

### Application Credentials and Configuration

- Kafka topic: `raw_transactions`
- Database name: `fraud_detection`
- Database user: `user`
- Database password: `password`
- Grafana URL: `http://localhost:3000`
- Grafana username: `admin`
- Grafana password: `admin`

## Commands and Execution Examples

These are the best commands to demonstrate the project in a submission or viva.

| Command | What it demonstrates | Expected visible output |
| --- | --- | --- |
| `docker compose up --build -d` | Full system startup | Container build and startup messages |
| `docker compose ps` | Service health | List of running containers and ports |
| `docker compose logs --tail=20 producer` | Normal transaction ingestion | `Produced: {...}` log lines |
| `docker compose logs --tail=20 hacker-producer` | Fraud-like transaction ingestion | `Produced: {...}` log lines with larger amounts and higher frequency |
| `docker compose logs --tail=80 spark-streaming-job` | Model generation and streaming execution | training output, Spark job startup, Kafka read, and batch processing logs |
| `docker compose exec timescaledb psql -U user -d fraud_detection -c "SELECT COUNT(*) AS total_transactions, SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_transactions FROM transactions;"` | Database output | SQL result showing total processed rows and flagged fraud rows |

The two producer scripts print transactions to standard output, which makes them ideal for screenshots:

- [`data_producer/normal_transaction_producer.py`](data_producer/normal_transaction_producer.py)
- [`data_producer/hacker_transaction_producer.py`](data_producer/hacker_transaction_producer.py)

## Grafana Dashboard

Once the stack is running, open `http://localhost:3000` and navigate to **Fraud Detection Dashboard**.

Existing dashboard visuals included in the repository:

- [`Fraud_alert_dig.gif`](Fraud_alert_dig.gif)
- [`Fraud_Dashboard.gif`](Fraud_Dashboard.gif)
- [`Select_dashboard.png`](Select_dashboard.png)

The dashboard reports:

- Fraud count over time
- Fraud percentage in the recent window
- Fraud rate by transaction method
- Fraud hotspots by country
- Recent fraud transactions

## Troubleshooting

### Clean restart

```bash
docker compose down -v --remove-orphans
docker compose up --build -d
```

### Check the streaming job

```bash
docker compose logs --tail=80 spark-streaming-job
```

### Check whether records are reaching the database

```bash
docker compose exec timescaledb psql -U user -d fraud_detection -c "SELECT COUNT(*) AS total_transactions, SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_transactions FROM transactions;"
```

If Grafana opens but the panels are empty, wait another 30 to 60 seconds and refresh the dashboard.

## Case Study

### Domain

**Finance / Banking**

### Problem Statement

Banks need to identify potentially fraudulent transactions as soon as they occur so that suspicious activity can be investigated or blocked before losses increase.

### Pipeline

| Stage | Implementation in this repository |
| --- | --- |
| Input | Synthetic transaction events produced by the two Kafka producers |
| Streaming ingestion | Kafka topic `raw_transactions` |
| Processing | Spark Structured Streaming parses JSON, joins account metadata, derives features, and calls the model |
| Prediction | Spark calls a fraud model rebuilt from the included training code and dataset |
| Output storage | TimescaleDB `transactions` table |
| Visualization | Grafana dashboard backed by SQL queries |

## Advantages and Limitations

### Advantages

- Spark Structured Streaming lets the project treat incoming Kafka events as a continuous table and process them incrementally.
- Kafka decouples data generation from data processing.
- Docker Compose makes the system reproducible for demos and academic evaluation.
- Grafana provides direct evidence of output for screenshots and presentations.
- The repository includes both training code and inference code, which strengthens the end-to-end narrative.

### Limitations

- The dataset is synthetic and relatively small compared with industrial fraud systems.
- The fraud model uses only a small set of engineered features.
- The producers simulate fraud patterns rather than capturing real adversarial behavior.
- This is a teaching/demo system, not a production-hardened banking platform.

## Model Retraining

The containerized demo automatically rebuilds the model before starting the Spark streaming job so that the runtime model always matches the installed Python packages. Manual retraining is still useful if your assignment requires separate screenshots of the machine-learning stage.

If `py -3` is not available on Windows, replace it with `python`.

### PowerShell

```powershell
Set-Location .\model_build
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python .\training_data_generation.py
python .\ml_model.py
Set-Location ..
docker compose restart spark-streaming-job
```

### Bash

```bash
cd model_build
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python training_data_generation.py
python ml_model.py
cd ..
docker compose restart spark-streaming-job
```

## Key Files for Academic Evaluation

| File | Why it matters |
| --- | --- |
| [`ASSIGNMENT_REPORT.md`](ASSIGNMENT_REPORT.md) | Submission-oriented write-up mapped to the rubric |
| [`RUN_AND_SUBMIT_GUIDE.md`](RUN_AND_SUBMIT_GUIDE.md) | Step-by-step operating guide for the final demo and screenshot capture |
| [`SCREENSHOT_GUIDE.md`](SCREENSHOT_GUIDE.md) | Exact commands and screenshot checklist |
| [`docker-compose.yml`](docker-compose.yml) | Defines the full multi-service stack |
| [`data_processor/fraud_detector.py`](data_processor/fraud_detector.py) | Main Spark Structured Streaming job |
| [`monitoring/init.sql`](monitoring/init.sql) | Database schema and TimescaleDB extension initialization |
| [`model_build/ml_model.py`](model_build/ml_model.py) | Fraud model training script |
| [`monitoring/grafana-dashboard/fraud_detection_dashboard.json`](monitoring/grafana-dashboard/fraud_detection_dashboard.json) | Dashboard queries and panels |

## References

1. NIST Big Data Public Working Group. *NIST Big Data Interoperability Framework: Volume 1, Big Data Definitions*. https://www.nist.gov/publications/nist-big-data-interoperability-framework-volume-1-big-data-definitions
2. Apache Spark. *Structured Streaming Programming Guide*. https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html
3. Apache Kafka. *Introduction*. https://kafka.apache.org/intro/
4. Docker Docs. *What is Docker Compose?* https://docs.docker.com/get-started/docker-concepts/the-basics/what-is-docker-compose/
5. Timescale Documentation. https://docs.timescale.com/
6. Grafana Docs. *PostgreSQL data source*. https://grafana.com/docs/grafana/latest/datasources/postgres/
