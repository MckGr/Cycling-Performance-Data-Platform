# Cycling Performance Data Platform

A semester project for **Introduction to Big Data (WPBD)** at the Polish-Japanese Academy of Information Technology (PJATK).

## Overview

This project implements a miniature data engineering platform that simulates a cycling training system. Synthetic cyclist profiles, training sessions and telemetry measurements are ingested into PostgreSQL. Database changes are captured by Debezium, published to Apache Kafka, transformed by Spark Structured Streaming and stored as Delta Lake tables on MinIO.

The goal is to demonstrate an end-to-end CDC and streaming analytics pipeline rather than build a production-grade cycling application.

## Architecture

```mermaid
flowchart LR
    CSV["Three CSV files"] --> PY["Python simulator"]
    PY --> PG["PostgreSQL"]
    PG -->|"Logical WAL / CDC"| DB["Debezium Connect"]
    DB -->|"JSON events"| K["Apache Kafka"]
    K --> SP["Spark Structured Streaming"]
    SP --> DL["Delta Lake on MinIO"]
    K --> V["Python validation consumer"]
    SR["Schema Registry"] --> V
    DL --> A["Spark batch analytics"]
    SP -.-> CP["Persistent checkpoints"]
```

All platform services run in Docker containers on a shared Compose network.

## Technology stack

| Technology | Purpose |
| --- | --- |
| Python | Synthetic data generation, ingestion, initialization and event validation |
| Docker / Docker Compose | Containerization and automated deployment |
| PostgreSQL 15 | Operational relational database |
| Debezium 2.7 | Change Data Capture via logical replication |
| Apache Kafka 3.8.1 | Event streaming in a single-node KRaft deployment |
| Confluent Schema Registry 7.7.0 | JSON Schema registration and retrieval |
| Apache Spark 3.5.1 | Streaming transformations and batch analytics |
| Delta Lake 3.2.0 | Transactional analytical storage |
| MinIO | S3-compatible object storage |

## Data model

The simulator generates three CSV datasets:

| Dataset | Records | Description |
| --- | ---: | --- |
| cyclists.csv | 10 | Cyclist profiles, age, body weight and FTP |
| activities.csv | 20 | Cycling training sessions and their status |
| measurements.csv | 2,000 | Power, heart rate, speed and cadence measurements |

Each cyclist can have multiple activities, and each activity contains 100 telemetry measurements.

```mermaid
erDiagram
    CYCLISTS ||--o{ ACTIVITIES : performs
    ACTIVITIES ||--o{ MEASUREMENTS : contains
    CYCLISTS {
        int cyclist_id PK
        string name
        int age
        float weight_kg
        int ftp_watts
    }
    ACTIVITIES {
        int activity_id PK
        int cyclist_id FK
        string activity_type
        date activity_date
        string status
    }
    MEASUREMENTS {
        int measurement_id PK
        int activity_id FK
        int elapsed_sec
        int power_w
        int heart_rate
        float speed_kmh
        int cadence
    }
```

All records are synthetic; no real athlete data is collected.

## Project structure

```text
.
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── simulator/
│   ├── generate_data.py
│   ├── simulate.py
│   └── requirements.txt
├── debezium/
│   └── postgres-connector.json
├── kafka/
│   ├── register_schemas.py
│   ├── consumer.py
│   └── requirements.txt
├── spark/
│   ├── stream_job.py
│   ├── spark_session.py
│   ├── read_parquet.py
│   └── read_delta.py
└── scripts/
    └── init_pipeline.py
```

CSV files are generated automatically in the container's data directory and retained in a Docker volume.

## Getting started

### Prerequisites

- Docker Desktop or Docker Engine with Docker Compose.
- Internet access for container images and first-run Spark dependencies.
- Available memory and disk space for the six continuously running services.

The project has been tested on macOS with an ARM64 processor.

### Deploy the platform

```bash
git clone https://github.com/MckGr/Cycling-Performance-Data-Platform.git
cd Cycling-Performance-Data-Platform
docker compose up -d --build
docker compose ps -a
```

On first launch, Compose initializes PostgreSQL and MinIO, registers the Debezium connector and JSON schemas, starts Spark, and runs the simulator. The initial Spark dependency download can take some time.

Inspect the initialization services:

```bash
docker compose logs data-init minio-init pipeline-init simulator
```

The initialization services and simulator should finish with exit code 0. PostgreSQL, Kafka, Debezium Connect, Schema Registry, MinIO and Spark should remain running.

### Service endpoints

| Service | Host endpoint | Docker endpoint |
| --- | --- | --- |
| PostgreSQL | 127.0.0.1:5433 | postgres:5432 |
| Kafka | 127.0.0.1:9092 | kafka:29092 |
| Debezium Connect | http://127.0.0.1:8083 | http://connect:8083 |
| Schema Registry | http://127.0.0.1:8085 | http://schema-registry:8081 |
| MinIO API | http://127.0.0.1:9000 | http://minio:9000 |
| MinIO Console | http://127.0.0.1:9001 | — |
| Spark UI | http://127.0.0.1:4040 | — |

Local demonstration credentials are configured in Docker Compose. PostgreSQL uses database `cycling_db`, user `cycling`, and password `cycling`. MinIO uses user `cycling` and password `cycling123`. These are demo credentials only.

## Implementation and semester tasks

### Task 1 — Business process and ingestion

The Python generator produces the three CSV files. The simulator creates or verifies tables dynamically from configured schemas, reads CSV records and inserts them into PostgreSQL using psycopg. Activity statuses progress through REGISTERED, IN_PROGRESS and FINISHED. Existing measurement IDs are skipped on subsequent runs.

Verify the operational records:

```bash
docker compose exec postgres psql -U cycling -d cycling_db -c "SELECT
  (SELECT COUNT(*) FROM cyclists) AS cyclists,
  (SELECT COUNT(*) FROM activities) AS activities,
  (SELECT COUNT(*) FROM measurements) AS measurements;"
```

### Task 2 — Change Data Capture

PostgreSQL runs with logical WAL replication. Debezium uses the PostgreSQL connector and pgoutput plugin to publish initial snapshot records and subsequent database changes.

| CDC operation | Meaning |
| --- | --- |
| r | Initial snapshot read |
| c | INSERT |
| u | UPDATE |
| d | DELETE |

Each JSON event includes before and after values where available, source metadata, operation type and timestamps.

```bash
curl -s http://localhost:8083/connectors/cycling-postgres-connector/status
docker compose exec postgres psql -U cycling -d cycling_db -c "SHOW wal_level;"
```

### Task 3 — Kafka and Schema Registry

Kafka stores events in three topics:

- cycling.public.cyclists
- cycling.public.activities
- cycling.public.measurements

The JSON schemas are registered under the corresponding topic-value subjects. The Python consumer retrieves those schemas and validates incoming JSON messages.

```bash
curl -s http://localhost:8085/subjects
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

To run the validation consumer on the host:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r kafka/requirements.txt
python kafka/consumer.py
```

The implementation uses plain JSON messages with application-level JSON Schema validation; it does not use Confluent's schema-ID wire format.

### Task 4 — Spark Structured Streaming

Spark subscribes to all three topics, parses CDC envelopes and normalizes event fields. The processing includes:

- Extracting source table, operation, Kafka topic, partition and offset.
- Handling before and after records.
- Converting speed from km/h to m/s and calculating relative FTP in W/kg.
- Converting activity dates and validating measurement ranges.
- Writing the event history with persistent streaming checkpoints.

Monitor the stream:

```bash
docker compose logs -f spark
```

The earlier local Parquet output and reader demonstrate file-based Spark analytics. The final streaming sink uses Delta Lake on MinIO.

### Task 5 — Delta Lake and MinIO

The final CDC event history is stored at:

```text
s3a://cycling-lake/cdc_events
```

Delta Lake stores data in Parquet files and maintains table versions in the _delta_log transaction log.

To inspect the stored objects:

```bash
docker compose exec minio mc alias set cycling http://127.0.0.1:9000 cycling cycling123
docker compose exec minio mc ls --recursive cycling/cycling-lake
```

Run batch analytics and inspect the Delta history:

```bash
docker compose run --rm --no-deps spark \
  /opt/spark/bin/spark-submit \
  --master "local[1]" \
  --conf spark.jars.ivy=/opt/spark/output/ivy \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4 \
  /opt/spark/app/read_delta.py
```

The reader reconstructs current measurements from the latest CDC event for each measurement ID, excluding deleted records, and calculates activity-level statistics such as average power, maximum power, average heart rate and speed.

### Task 6 — Automation and reliability

Docker Compose coordinates service startup through health checks and dependency conditions. One-shot initialization services prepare the database, create the MinIO bucket, register the connector and register the schemas.

Reliability mechanisms include:

- Persistent volumes for PostgreSQL, Kafka, MinIO, generated data and Spark output/checkpoints.
- Retry logic while waiting for the Debezium connector REST status.
- Idempotent initialization and measurement insertion.
- Spark streaming checkpoints for recovery after a restart.
- Duplicate event checks using the Kafka topic, partition and offset.

These mechanisms support local recovery and repeatable deployment; they do not constitute a highly available production architecture.

## Verified results

A clean deployment was tested using a separate Compose project and fresh volumes.

| Verification | Observed result |
| --- | ---: |
| Cyclists in PostgreSQL | 10 |
| Activities in PostgreSQL | 20 |
| Measurements in PostgreSQL | 2,000 |
| Total CDC events in Delta Lake | 2,070 |
| Current measurements reconstructed from Delta Lake | 2,000 |
| Duplicate Kafka event identities in Delta Lake | 0 |

CDC breakdown from the clean run:

| Table | Operation | Events |
| --- | --- | ---: |
| cyclists | Snapshot (r) | 10 |
| activities | Snapshot (r) | 20 |
| measurements | Insert (c) | 2,000 |
| activities | Update (u) | 40 |
| **Total** | | **2,070** |

The 40 updates represent two status changes for each of the 20 activities. Spark also recovered an update to a measurement after a restart in a separate test. An earlier JSON consumer validation run reported 2,037 valid messages and zero invalid messages, before the final clean deployment.

### Reproduce a live CDC update

```bash
docker compose exec postgres psql -U cycling -d cycling_db -c \
  "UPDATE measurements SET power_w = 320 WHERE measurement_id = 1;"
docker compose logs --tail=80 spark
```

The change should appear as an update event and be appended to the Delta event history. If the measurement already has the desired value, select a different valid test value. This test adds historical CDC events; the clean-run event count above is therefore not a fixed count after subsequent updates.

### Stop and restart

```bash
docker compose down
docker compose up -d
```

Named volumes remain available. Do not use the volume-removal flag unless a destructive reset of the selected project is intended.

### Test a completely fresh installation

Stop the main stack first, since container names and published ports are fixed.

```bash
docker compose down
docker compose -p cycling-clean-test up -d --build
docker compose -p cycling-clean-test ps -a
docker compose -p cycling-clean-test logs pipeline-init simulator
```

Use a previously unused project name to create fresh project-scoped volumes. After the test:

```bash
docker compose -p cycling-clean-test down
docker compose up -d
```

## Limitations

- This is a local educational platform with single-node Kafka and local-mode Spark, not a distributed production deployment.
- The JSON schemas are used for application-level validation rather than schema-ID serialization.
- The MinIO container uses a third-party archived multi-architecture image because the original public image could not be pulled during development. Verify image provenance and use an approved image before any production deployment.
- Demo credentials and plaintext local connections are unsuitable for production.
- The observed absence of duplicate Kafka event identities is a test result, not a universal exactly-once guarantee.
- Synthetic data demonstrates pipeline behavior and is not intended for sports science conclusions.

## Author

Maciej Grubek — PJATK, Introduction to Big Data (WPBD).
