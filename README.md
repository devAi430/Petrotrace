# Oil & Gas Telemetry Intelligence Platform

A telemetry analytics platform for **downstream/midstream data pipelines** built with  
**Python, Spark, Kafka (Redpanda), MinIO (S3)**, with optional integration to **Snowflake** and **Datadog**.

---

## Quick Start (Local)

### Prerequisites
- Docker + docker-compose  
- Java 11+  
- Apache Spark 3.4+ (with `spark-submit` on PATH)  
- Python 3.10+  

### 1. Start infrastructure (Kafka/Redpanda + MinIO)
```bash
docker compose up -d
./scripts/init_minio_and_kafka.sh
```
- Redpanda Console: http://localhost:8080  
- MinIO Console: http://localhost:9001 (login: minio/minio123)

### 2. Run telemetry simulator
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r telemetry_simulator/requirements.txt
python telemetry_simulator/generate_telemetry.py
```

### 3. Run Spark streaming job
```bash
./scripts/submit_spark.sh
```
Outputs written to MinIO buckets:
- `s3a://og-raw/...`  
- `s3a://og-curated/...`  
- `s3a://og-anomalies/...`  

---

## Optional: Snowflake

Set environment variables before running Spark:
```
export SNOWFLAKE_ENABLED=true
export SNOWFLAKE_USER=...
export SNOWFLAKE_PASSWORD=...
export SNOWFLAKE_ACCOUNT=...
export SNOWFLAKE_WAREHOUSE=...
export SNOWFLAKE_DATABASE=TELEMETRY
export SNOWFLAKE_SCHEMA=PUBLIC
export SNOWFLAKE_ROLE=...
```
Tables expected:
- `CURATED_TELEMETRY`  
- `ANOMALY_EVENTS`  

---

## Optional: Datadog

Set these variables:
```
export DD_AGENT_HOST=127.0.0.1
export DD_DOGSTATSD_PORT=8125
export DD_ENV=dev
export DD_SERVICE=og-telemetry
export DD_VERSION=0.1.0
```
Metrics:
- `pipeline.ingest.records`  
- `pipeline.spark.microbatch.rows`  
- `pipeline.anomalies.count`  

---

## Repository Layout

```
docker-compose.yml
configs/
  .env.example
  spark-defaults.conf
scripts/
  init_minio_and_kafka.sh
  submit_spark.sh
telemetry_simulator/
  requirements.txt
  config.yml
  generate_telemetry.py
observability/
  datadog_metrics.py
  dashboards/datadog_dashboard.json
spark_jobs/
  streaming_job.py
  utils.py
  schemas.py
data/
  sample_historical.csv
ml/
  train_isolation_forest.py
  requirements.txt
snowflake/
  schema.sql
infra/terraform/
  main.tf
  variables.tf
  outputs.tf
```

---

## Clean Up
```bash
docker compose down -v
```
