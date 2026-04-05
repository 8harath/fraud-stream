# Assignment Report: Apache Spark Structured Streaming for Real-Time Fraud Detection

## Tool Identified in the Repository

The Big Data tool selected for this submission is **Apache Spark Structured Streaming**.

This repository uses Spark Structured Streaming as the central computation engine, while Kafka acts as the streaming source, TimescaleDB stores processed events, and Grafana visualizes the results.

## 1. INTRODUCTION

### 1.1 What Is Big Data?

Big Data refers to data workloads whose scale or complexity exceed the capabilities of traditional data-processing approaches. A common way to explain Big Data is through the three core characteristics:

- **Volume**: large amounts of data
- **Velocity**: high speed of data generation and processing
- **Variety**: multiple data formats and sources

This repository is most strongly aligned with **velocity**, because it continuously produces and processes live transaction events rather than handling a fixed static file.

### 1.2 Selected Tool: Apache Spark Structured Streaming

Apache Spark Structured Streaming is Spark's high-level stream processing engine. It lets developers express streaming logic using the same DataFrame-style programming model used for batch analytics. This makes it appropriate for Big Data systems that need scalable processing, incremental execution, and integration with distributed storage and messaging systems.

### 1.3 Role of the Tool in the Big Data Ecosystem

In this project, Spark Structured Streaming occupies the **processing layer** of the Big Data stack:

- **Kafka** provides ingestion of streaming events.
- **Spark Structured Streaming** reads, transforms, enriches, and classifies those events.
- **TimescaleDB** stores the processed data for downstream analysis.
- **Grafana** provides the presentation layer for operational monitoring.

This division of responsibilities reflects a standard modern streaming analytics architecture.

### 1.4 Repository Evidence for the Selected Tool

The selected tool is explicitly implemented in the following files:

- [`data_processor/fraud_detector.py`](data_processor/fraud_detector.py): creates the Spark session, reads Kafka with `readStream`, transforms records, and writes output with `writeStream`
- [`docker-compose.yml`](docker-compose.yml): launches the Spark master and worker services and runs `spark-submit`
- [`data_processor/Dockerfile.spark`](data_processor/Dockerfile.spark): builds the Spark runtime used for the streaming job
- [`model_build/ml_model.py`](model_build/ml_model.py): rebuilds the fraud model used by the streaming job at startup

### 1.5 Architecture Diagram

![Architecture Diagram](Fraud_alert_dig.gif)

## 2. INSTALLATION & SETUP

### 2.1 Prerequisites

- Docker Desktop, or Docker Engine with Docker Compose plugin
- Recommended memory: 8 GB or more
- Python 3.9+ only if local model retraining is required

### 2.2 Services in the Stack

| Service | Role |
| --- | --- |
| Zookeeper | Kafka coordination |
| Kafka broker | Event ingestion |
| Producer | Normal transaction generator |
| Hacker producer | Suspicious transaction generator |
| Spark master | Coordinates Spark cluster |
| Spark worker 1 | Extra Spark worker |
| Spark worker 2 | Extra Spark worker |
| Spark streaming job | Runs model generation and the streaming fraud detection submission |
| TimescaleDB | Output data store |
| Grafana | Visualization layer |

### 2.3 Main Setup Command

```bash
docker compose up --build -d
```

This command is enough to build and start the core streaming system.

### 2.4 Environment and Configuration

The repository already contains the main configuration files required to run the project:

- [`docker-compose.yml`](docker-compose.yml) for service orchestration
- [`monitoring/init.sql`](monitoring/init.sql) for database schema initialization
- [`monitoring/grafana-dashboard/datasource.yaml`](monitoring/grafana-dashboard/datasource.yaml) for Grafana datasource provisioning
- [`monitoring/grafana-dashboard/dashboard-provider.yaml`](monitoring/grafana-dashboard/dashboard-provider.yaml) for dashboard provisioning

Important runtime settings:

- Kafka topic: `raw_transactions`
- Database: `fraud_detection`
- Database user: `user`
- Database password: `password`
- Grafana URL: `http://localhost:3000`
- Grafana credentials: `admin` / `admin`

### 2.5 Verification Commands

```bash
docker compose ps
docker compose logs --tail=20 producer
docker compose logs --tail=80 spark-streaming-job
```

These commands are screenshot-friendly and give direct evidence that the stack is running.

## 3. COMMANDS & EXECUTION

Below are executable examples that can be used directly in the assignment report.

| No. | Command | Purpose | Expected Output |
| --- | --- | --- | --- |
| 1 | `docker compose up --build -d` | Build and start the full stack | Containers are created and started |
| 2 | `docker compose ps` | Confirm running services | Table of services, states, and ports |
| 3 | `docker compose logs --tail=20 producer` | Show normal transaction generation | Printed JSON transactions from the normal producer |
| 4 | `docker compose logs --tail=20 hacker-producer` | Show suspicious transaction generation | Printed JSON transactions with fraud-like behavior |
| 5 | `docker compose logs --tail=80 spark-streaming-job` | Show model generation and Spark streaming execution | model training output, Spark startup, and streaming logs |
| 6 | `docker compose exec timescaledb psql -U user -d fraud_detection -c "SELECT COUNT(*) AS total_transactions, SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_transactions FROM transactions;"` | Show processed output in the database | SQL table with transaction counts |

### 3.1 Commands for Optional Model Retraining

If `py -3` is not available on Windows, replace it with `python`.

PowerShell:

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

Bash:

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

### 3.2 Input and Output Visibility

The repository provides visible input and output at multiple layers:

- Producer scripts print emitted transactions to the terminal
- The Spark streaming job logs include model generation output before the streaming job starts
- The model training script prints classification metrics and ROC AUC
- The database can be queried with `psql`
- Grafana presents live charts and tables

This makes the system appropriate for screenshot-based academic documentation.

## 4. CASE STUDY

### 4.1 Domain

**Finance / Banking**

### 4.2 Problem

Financial institutions need to detect anomalous transaction behavior in real time so that fraud can be escalated or blocked before losses spread.

### 4.3 Pipeline

| Step | Implementation |
| --- | --- |
| Input | Two Python producers create synthetic normal and suspicious transaction events |
| Ingestion | Kafka stores the incoming events in the `raw_transactions` topic |
| Parsing | Spark reads JSON records from Kafka and applies a schema |
| Enrichment | Spark joins each event with account metadata from the database |
| Feature derivation | Spark computes account age and transaction hour |
| Prediction | Spark calls a fraud model rebuilt from the included training code and dataset to produce `is_fraud` |
| Output | Processed rows are written to the `transactions` table |
| Monitoring | Grafana queries TimescaleDB and displays fraud trends |

### 4.4 Evidence in Source Code

- Kafka producers:
  - [`data_producer/normal_transaction_producer.py`](data_producer/normal_transaction_producer.py)
  - [`data_producer/hacker_transaction_producer.py`](data_producer/hacker_transaction_producer.py)
- Spark processing logic:
  - [`data_processor/fraud_detector.py`](data_processor/fraud_detector.py)
- Database schema:
  - [`monitoring/init.sql`](monitoring/init.sql)
- Dashboard queries:
  - [`monitoring/grafana-dashboard/fraud_detection_dashboard.json`](monitoring/grafana-dashboard/fraud_detection_dashboard.json)

## 5. ADVANTAGES / DISADVANTAGES

### 5.1 Advantages of Using Spark Structured Streaming in This Project

- It supports continuous processing of incoming data without rewriting the system around manual polling loops.
- It uses the DataFrame programming model, which is easier to explain and maintain than lower-level stream-processing code.
- It integrates well with Kafka as a streaming source.
- It scales better than single-process scripts when transaction rates increase.
- It supports checkpointing, which improves recoverability of the streaming job.

### 5.2 Disadvantages / Limitations

- Running the full stack requires multiple services and more resources than a simple script-based demo.
- For a classroom project, the infrastructure can feel heavy compared with the amount of synthetic data used.
- The ML model is basic and not trained on real banking data.
- The repository does not implement advanced fraud analytics such as feature stores, online model serving, or feedback loops.

## 6. REFERENCES

1. NIST Big Data Public Working Group. *NIST Big Data Interoperability Framework: Volume 1, Big Data Definitions*. https://www.nist.gov/publications/nist-big-data-interoperability-framework-volume-1-big-data-definitions
2. Apache Spark. *Structured Streaming Programming Guide*. https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html
3. Apache Kafka. *Introduction*. https://kafka.apache.org/intro/
4. Docker Docs. *What is Docker Compose?* https://docs.docker.com/get-started/docker-concepts/the-basics/what-is-docker-compose/
5. Timescale Documentation. https://docs.timescale.com/
6. Grafana Docs. *PostgreSQL data source*. https://grafana.com/docs/grafana/latest/datasources/postgres/

## Conclusion

This repository now contains both the implementation and the assignment-facing documentation needed for submission. The Big Data tool is clearly identified, the installation and execution steps are explicit, the case study is mapped to the finance domain, the command flow is screenshot-ready, and the references section is present.
