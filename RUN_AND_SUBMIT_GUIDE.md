# Run and Submit Guide

This file is the final practical guide for running the project, capturing evidence, and packaging the assignment for a high-scoring university submission.

Use this together with:

- [README.md](README.md)
- [ASSIGNMENT_REPORT.md](ASSIGNMENT_REPORT.md)
- [SCREENSHOT_GUIDE.md](SCREENSHOT_GUIDE.md)

## Goal

By following the steps in this file, you will be able to:

1. start the full streaming fraud detection system from a clean state
2. verify that Kafka, Spark, TimescaleDB, and Grafana are working
3. capture the best screenshots for the assignment
4. present the repository as a complete Big Data case study based on Apache Spark Structured Streaming

## What to Submit

At minimum, submit:

1. the repository or GitHub link
2. [ASSIGNMENT_REPORT.md](ASSIGNMENT_REPORT.md) or its contents in your report format
3. the screenshots listed in this guide

If your instructor allows appendices, include the screenshot checklist and selected terminal outputs.

## Before You Start

### Software Required

- Docker Desktop running successfully
- Web browser
- Optional: Python 3.9+ only if you want to retrain the model

### Hardware Recommendation

- 8 GB RAM minimum
- 10 GB free disk space recommended

## Best Demo Strategy

For the strongest submission, do a **fresh run** before taking screenshots. Do not reuse a stale environment unless you already confirmed that all services and the dashboard are updating correctly.

## Step 1: Open the Project Folder

PowerShell:

```powershell
Set-Location "C:\path\to\streaming_fraud_detection"
```

Bash:

```bash
cd /path/to/streaming_fraud_detection
```

## Step 2: Reset Previous Containers for a Clean Demo

This is the safest choice before taking final screenshots.

```bash
docker compose down -v --remove-orphans
```

What this does:

- removes old containers
- removes the old database volume
- ensures the initialization SQL runs again
- avoids stale screenshots and duplicated state

Screenshot to capture:

- Optional terminal screenshot of the cleanup command

## Step 3: Start the Full Stack

```bash
docker compose up --build -d
```

Wait at least **60 to 120 seconds** for all services to build, start, initialize the database, and begin generating transactions.

During this period, `spark-streaming-job` also regenerates the training dataset and fraud model before launching the Spark streaming job.

Screenshot to capture:

- Terminal output showing successful startup

Recommended screenshot name:

- `01-stack-startup.png`

## Step 4: Verify Running Services

```bash
docker compose ps
```

You should see:

- `zookeeper`
- `broker`
- `producer`
- `hacker-producer`
- `spark-master`
- `spark-worker-1`
- `spark-worker-2`
- `spark-streaming-job`
- `timescaledb`
- `grafana`

Screenshot to capture:

- Running containers and ports

Recommended screenshot name:

- `02-running-services.png`

## Step 5: Capture Input Stream Evidence

### Normal Producer

```bash
docker compose logs --tail=20 producer
```

Expected evidence:

- log lines starting with `Produced:`
- modest transaction amounts
- lower transaction counts in the last 24 hours

Screenshot to capture:

- terminal output from the normal producer

Recommended screenshot name:

- `03-normal-producer.png`

### Hacker Producer

```bash
docker compose logs --tail=20 hacker-producer
```

Expected evidence:

- log lines starting with `Produced:`
- larger transaction amounts
- higher `user_transactions_last_24h` values

Screenshot to capture:

- terminal output from the suspicious producer

Recommended screenshot name:

- `04-hacker-producer.png`

## Step 6: Capture Spark Processing Evidence

```bash
docker compose logs --tail=80 spark-streaming-job
```

Expected evidence:

- model training output and saved-model message
- wait-for-it output confirming service readiness
- `spark-submit` startup
- Spark streaming execution logs

Screenshot to capture:

- terminal output proving Spark Structured Streaming is running

Recommended screenshot name:

- `05-spark-streaming.png`

## Step 7: Capture Database Output Evidence

Use one or both of these queries.

### Summary Count Query

```bash
docker compose exec timescaledb psql -U user -d fraud_detection -c "SELECT COUNT(*) AS total_transactions, SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_transactions FROM transactions;"
```

### Latest Fraud Query

```bash
docker compose exec timescaledb psql -U user -d fraud_detection -c "SELECT transaction_id, transaction_amount, location, transaction_method, transaction_time FROM transactions WHERE is_fraud = TRUE ORDER BY transaction_id DESC LIMIT 10;"
```

Expected evidence:

- non-zero processed rows
- at least some rows marked as fraud

Screenshot to capture:

- SQL output from TimescaleDB

Recommended screenshot names:

- `06-database-summary.png`
- `07-recent-fraud-rows.png`

## Step 8: Capture Spark UI

Open:

```text
http://localhost:8080
```

Expected evidence:

- Spark master page
- active worker nodes
- active application

Screenshot to capture:

- Spark master UI

Recommended screenshot name:

- `08-spark-ui.png`

## Step 9: Capture Grafana Login

Open:

```text
http://localhost:3000
```

Login:

- Username: `admin`
- Password: `admin`

Screenshot to capture:

- login page or successful post-login landing page

Recommended screenshot name:

- `09-grafana-login.png`

## Step 10: Capture Grafana Dashboard

Open the dashboard:

```text
Fraud Detection Dashboard
```

Recommended panels to include:

- Total frauds in the last 10 minutes
- Fraud count per 1 minute
- Total fraud percentage in 10 minutes
- Fraud rate per transaction type
- Fraud hotspots by country
- Recent fraud transactions

Take at least two screenshots if needed:

- one for the upper summary charts
- one for the lower geographic and table panels

Recommended screenshot names:

- `10-dashboard-top.png`
- `11-dashboard-bottom.png`

## Step 11: Optional Model Retraining Evidence

Only do this if your assignment specifically wants the ML training stage.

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

Recommended screenshots:

- training data generation output
- model training metrics
- restart of `spark-streaming-job`

## Best Screenshot Set for Full Marks

If you want the strongest evidence set, capture these eleven items:

1. stack startup command
2. running containers
3. normal producer logs
4. hacker producer logs
5. Spark streaming logs
6. database summary query
7. recent fraud SQL rows
8. Spark UI
9. Grafana login or landing page
10. Grafana dashboard top half
11. Grafana dashboard bottom half

## What to Write Under Each Screenshot

Use short academic captions like these:

- "Figure 1. Docker Compose successfully started the full Big Data pipeline."
- "Figure 2. All streaming, storage, and visualization services are running."
- "Figure 3. Kafka producer continuously emits normal banking transactions."
- "Figure 4. Fraud-like transaction generator emits suspicious events."
- "Figure 5. Apache Spark Structured Streaming consumes Kafka events and executes the fraud detection pipeline."
- "Figure 6. Processed records are stored in TimescaleDB."
- "Figure 7. Recent fraudulent transactions can be queried from the output database."
- "Figure 8. Spark cluster UI confirms distributed processing components are active."
- "Figure 9. Grafana provides access to the monitoring dashboard."
- "Figure 10. Dashboard panels show live fraud metrics and trends."

## Report Packaging Advice

Use this order in the final document:

1. Title
2. Introduction to Big Data
3. Selected tool: Apache Spark Structured Streaming
4. Tool role in ecosystem
5. Architecture diagram
6. Installation and setup
7. Commands and execution
8. Case study
9. Advantages and disadvantages
10. References
11. Screenshots appendix

The repository already provides this content in:

- [ASSIGNMENT_REPORT.md](ASSIGNMENT_REPORT.md)

## Troubleshooting

### Problem: containers start but dashboard is empty

Action:

1. wait 30 to 60 seconds
2. refresh Grafana
3. check producer logs
4. check Spark logs
5. rerun the SQL count query

### Problem: data is not appearing in the database

Check:

```bash
docker compose logs --tail=80 spark-streaming-job
docker compose logs --tail=40 producer
docker compose logs --tail=40 hacker-producer
```

### Problem: you want a fully clean rerun before final screenshots

Run:

```bash
docker compose down -v --remove-orphans
docker compose up --build -d
```

## Final Checklist Before Submission

- [ ] README is present and up to date
- [ ] ASSIGNMENT_REPORT is included
- [ ] screenshot evidence is captured
- [ ] Spark logs show the streaming job is active
- [ ] SQL query shows processed transactions
- [ ] Grafana dashboard is visible
- [ ] references section is included
- [ ] case study is clearly identified as finance/banking
