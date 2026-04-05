# Screenshot Guide for Submission

This file lists the best commands and screens to capture for a university assignment submission based on this repository.

If your machine uses the legacy Compose CLI, replace `docker compose` with `docker-compose`.

For the full end-to-end operating procedure, use [RUN_AND_SUBMIT_GUIDE.md](RUN_AND_SUBMIT_GUIDE.md).

## Recommended Screenshot Sequence

### Screenshot 1: Stack Startup

Command:

```bash
docker compose up --build -d
```

Capture:

- The terminal showing that the services were built and started

Why it matters:

- Proves installation and startup of the Big Data stack

### Screenshot 2: Running Containers

Command:

```bash
docker compose ps
```

Capture:

- The list of running services and mapped ports

Why it matters:

- Proves that Kafka, Spark, TimescaleDB, and Grafana are live

### Screenshot 3: Normal Transaction Producer

Command:

```bash
docker compose logs --tail=20 producer
```

Capture:

- Log lines beginning with `Produced:`

Why it matters:

- Shows streaming input generation

### Screenshot 4: Fraud-Like Transaction Producer

Command:

```bash
docker compose logs --tail=20 hacker-producer
```

Capture:

- Log lines beginning with `Produced:`
- Prefer lines showing higher transaction amounts

Why it matters:

- Shows the suspicious input stream used by the case study

### Screenshot 5: Spark Structured Streaming Job

Command:

```bash
docker compose logs --tail=80 spark-streaming-job
```

Capture:

- Model training output if present
- Spark startup lines
- Streaming execution lines

Why it matters:

- Proves that the repository can rebuild the model and run Apache Spark Structured Streaming end to end

### Screenshot 6: Database Output

Command:

```bash
docker compose exec timescaledb psql -U user -d fraud_detection -c "SELECT COUNT(*) AS total_transactions, SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_transactions FROM transactions;"
```

Capture:

- SQL result showing processed rows and detected fraud rows

Why it matters:

- Demonstrates concrete system output

### Screenshot 7: Grafana Login or Dashboard Landing

Open:

```text
http://localhost:3000
```

Capture:

- Login page or dashboard home page

Why it matters:

- Shows monitoring access and dashboard tooling

### Screenshot 8: Fraud Detection Dashboard

Open the dashboard named:

```text
Fraud Detection Dashboard
```

Capture:

- Fraud count chart
- Fraud percentage gauge
- Recent fraud transactions table

Why it matters:

- Provides the strongest visual proof of end-to-end streaming analytics

### Screenshot 9: Spark UI

Open:

```text
http://localhost:8080
```

Capture:

- Spark master page showing workers and active application

Why it matters:

- Shows the processing cluster behind the streaming job

## Optional Retraining Screenshots

If you want to document model retraining, capture these as well.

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

Recommended captures:

- `python .\training_data_generation.py`
- `python .\ml_model.py`
- `docker compose restart spark-streaming-job`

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

## Minimum Set for a Strong Submission

If the assignment only allows a small number of screenshots, use these:

1. `docker compose up --build -d`
2. `docker compose ps`
3. `docker compose logs --tail=20 producer`
4. `docker compose logs --tail=80 spark-streaming-job`
5. SQL output from TimescaleDB
6. Grafana dashboard

## Existing Visual Assets in the Repository

The repository already includes dashboard visuals that can support the write-up:

- [`Fraud_alert_dig.gif`](Fraud_alert_dig.gif)
- [`Fraud_Dashboard.gif`](Fraud_Dashboard.gif)
- [`Select_dashboard.png`](Select_dashboard.png)
