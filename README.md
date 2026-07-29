# Insurance CDC Platform

## Table of Contents

- Architecture
- Features
- Technology Stack
- Project Structure
- Installation
- Pipeline Flow
- Running the Platform
- Screenshots
- Future Improvements
- Author

## Highlights

- Real-time Change Data Capture (CDC)
- Event-driven architecture
- Streaming analytics pipeline
- Incremental merge processing
- Checkpoint and audit tracking
- Production-ready orchestration with Airflow
- Docker-ready deployment



A production-style Change Data Capture (CDC) platform that streams changes from SQL Server into ClickHouse using Debezium, Kafka, Spark Structured Streaming, Python Merge Engine, and Apache Airflow.

---

# Insurance CDC Platform

![Python](https://img.shields.io/badge/Python-3.8-blue)
![Spark](https://img.shields.io/badge/Spark-3.5-orange)
![Kafka](https://img.shields.io/badge/Kafka-4.1-black)
![ClickHouse](https://img.shields.io/badge/ClickHouse-Latest-yellow)
![Airflow](https://img.shields.io/badge/Airflow-3.x-red)
![License](https://img.shields.io/badge/License-MIT-green)

## Architecture

## Architecture Overview

The platform implements an end-to-end CDC pipeline that captures transactional changes from SQL Server and delivers them into an analytical ClickHouse warehouse using Apache Kafka and Spark Structured Streaming. Apache Airflow orchestrates the workflow while a custom Python merge engine applies incremental updates and soft deletes.

<p align="center">
    <img src="docs/images/insurance_cdc_architecture.png" width="1000">
</p>

---

## Technology Stack
| Component        | Technology                 |
| ---------------- | -------------------------- |
| Source Database  | SQL Server                 |
| CDC              | Debezium                   |
| Streaming        | Apache Kafka 4.1           |
| Processing       | Spark Structured Streaming |
| Data Warehouse   | ClickHouse                 |
| Orchestration    | Apache Airflow             |
| Language         | Python                     |
| OS               | Ubuntu Linux               |
| Containerization | Docker                     |


---

## Project Structure

```text
insurance-cdc-platform/
│
├── airflow/
│   └── dags/
│
├── clickhouse/
│   ├── ddl/
│   └── queries/
│
├── config/
│
├── consumer/
│
├── debezium/
│
├── docker/
│
├── docs/
│   └── images/
│
├── merge/
│
├── producer/
│
├── spark/
│
├── tests/
│
└── README.md
```

---
## Instalation

git clone https://github.com/TunjiOseni/insurance-cdc-platform.git

cd insurance-cdc-platform

python3 -m venv kafka_venv

source kafka_venv/bin/activate

pip install -r requirements.txt

---

## Data Flow

The platform captures changes from SQL Server using Debezium, streams them through Apache Kafka, processes them in real time with Spark Structured Streaming, loads them into ClickHouse staging tables, and finally applies UPSERT and soft-delete logic through a Python merge engine orchestrated by Apache Airflow.

## Pipeline Flow

SQL Server
      │
      ▼
Debezium
      │
      ▼
Kafka Topic
      │
      ▼
Spark Streaming
      │
      ▼
ClickHouse
      │
      ▼
Merge Engine
      │
      ▼
Analytics

---
## Features

✔ SQL Server CDC

✔ Debezium Change Capture

✔ Apache Kafka Streaming

✔ Spark Structured Streaming

✔ ClickHouse Data Warehouse

✔ Merge Engine

✔ Airflow Orchestration

✔ Incremental Processing

✔ Checkpoint Recovery

✔ Audit Logging


---

## Running the Platform

### Start Services

```bash
docker compose up -d
```

### Start Spark Streaming

```bash
python spark/streaming_job.py
```

### Run Merge Engine

```bash

---

## Clickhouse

Row 1:
──────
PolicyID:            1
PolicyNumber:        POL2026000001
CustomerID:          2279
ProductID:           10
AgentID:             20
BranchID:            8
PolicyStartDate:     2025-10-17
PolicyEndDate:       2026-10-17
PremiumAmount:       0
PaymentFrequency:    Half-yearly
SumAssured:          0
PolicyStatus:        ACTIVE
DateCreated:         2026-07-05 11:40:33.103
PolicyTermYears:     1
CustomerKey:         ᴺᵁᴸᴸ
ProductKey:          ᴺᵁᴸᴸ
AgentKey:            ᴺᵁᴸᴸ
BranchKey:           ᴺᵁᴸᴸ
PolicyKey:           1
ProcessingTimestamp: 2026-07-25 21:59:14.593
IsDeleted:           0

Row 2:
──────
PolicyID:            2
PolicyNumber:        POL2026000002
CustomerID:          2796
ProductID:           5
AgentID:             66
BranchID:            2
PolicyStartDate:     2026-02-28
PolicyEndDate:       2027-02-28
PremiumAmount:       0
PaymentFrequency:    Monthly
SumAssured:          0
PolicyStatus:        ACTIVE
DateCreated:         2026-07-05 11:40:33.110
PolicyTermYears:     1
CustomerKey:         ᴺᵁᴸᴸ
ProductKey:          ᴺᵁᴸᴸ
AgentKey:            ᴺᵁᴸᴸ
BranchKey:           ᴺᵁᴸᴸ
PolicyKey:           2
ProcessingTimestamp: 2026-07-25 21:59:14.593
IsDeleted:           0

---


### Trigger Airflow DAG

## Airflow DAG

![Airflow DAG](images/airflow.png)
```text
insurance_cdc_pipeline
```

---

## Screenshots

| Component | Screenshot |
|-----------|------------|
| Airflow DAG | ![](docs/images/airflow.png) |
| Kafka Topic | ![](docs/images/kafka-topic.png) |
| Spark Streaming | ![](docs/images/spark-stream.png) |
| ClickHouse | ![](docs/images/clickhouse-query.png) |
| Merge Engine | ![](docs/images/merge-engine.png) |


## Author

## Author

**Tunji Oseni**

Senior Data Engineer

GitHub:
https://github.com/TunjiOseni

LinkedIn:


Email:
tunjiosening@yahoo.com
