# Insurance CDC Platform

A real-time Change Data Capture (CDC) platform that streams policy changes from Microsoft SQL Server into a ClickHouse analytical warehouse using Debezium, Apache Kafka, Spark Structured Streaming, Python, and Apache Airflow.

---

## Architecture

<p align="center">
  <img src="docs/architecture/images/insurance_cdc_architecture.png"
       alt="Insurance CDC Platform Architecture"
       width="900">
</p>

---

## Overview

This project demonstrates how to build an enterprise-grade real-time data pipeline capable of capturing inserts, updates, and deletes from a transactional SQL Server database and loading them into a dimensional data warehouse.

The platform consists of:

- SQL Server transactional database
- Debezium SQL Server CDC Connector
- Apache Kafka
- Apache Spark Structured Streaming
- ClickHouse Landing Tables
- Python Merge Engine
- ClickHouse Star Schema
- Apache Airflow Orchestration

---

## Architecture

```
                 SQL Server
                      │
                SQL Server CDC
                      │
                Debezium Connector
                      │
                  Apache Kafka
                      │
          Spark Structured Streaming
                      │
        fact_policy_stream (Landing)
                      │
             Python Merge Engine
                      │
             ClickHouse Star Schema
                      │
                Apache Airflow
```

---

## Technology Stack

| Layer | Technology |
|--------|------------|
| Source Database | Microsoft SQL Server |
| CDC | Debezium |
| Event Streaming | Apache Kafka |
| Stream Processing | Apache Spark Structured Streaming |
| Landing Layer | ClickHouse |
| Merge Engine | Python |
| Data Warehouse | ClickHouse Star Schema |
| Orchestration | Apache Airflow |
| Containerization | Docker |
| Version Control | Git & GitHub |

---

## Project Structure

```
insurance-cdc-platform/
│
├── airflow/
├── archive/
├── clickhouse/
├── config/
├── debezium/
├── docker/
├── docs/
├── merge/
├── spark/
├── tests/
├── checkpoints/
├── logs/
├── state/
├── requirements.txt
└── README.md
---

```
## Features

- Real-time CDC from SQL Server
- Debezium SQL Server Connector
- Kafka Event Streaming
- Spark Structured Streaming
- ClickHouse Landing Layer
- Incremental Merge Engine
- Soft Delete Support
- Offset Checkpointing
- ETL Audit Logging
- Airflow Orchestration
- Star Schema Data Warehouse


## Repository Structure

insurance-cdc-platform/
│
├── airflow/
├── clickhouse/
│   ├── ddl/
│   └── queries/
├── config/
├── consumer/
├── debezium/
├── docker/
├── docs/
│   └── architecture/
├── merge/
├── producer/
├── spark/
├── spark_jobs/
├── tests/
├── README.md
└── requirements.txt

---

# Step 5: Add a Data Flow Section

````markdown
## Data Flow

```text
SQL Server
     │
     ▼
Debezium
     │
     ▼
Kafka
     │
     ▼
Spark Streaming
     │
     ▼
fact_policy_stream
     │
     ▼
Python Merge Engine
     │
     ▼
fact_policy
     │
     ▼
Airflow Monitoring
```



## CDC Operations

The pipeline supports:

- Create (c)
- Update (u)
- Delete (d)
- Snapshot (r)

Delete events are implemented as soft deletes by inserting a new record with:

```
IsDeleted = 1
```

allowing complete history to be preserved.

---

## Landing Table

Incoming Kafka events are stored in

```
insurance_dw.fact_policy_stream
```

Each record contains

- Kafka Partition
- Kafka Offset
- CDC Operation
- Processing Timestamp

which enables incremental processing.

---

## Merge Process

The merge engine:

1. Reads the last checkpoint
2. Retrieves new CDC events
3. Processes inserts
4. Processes updates
5. Processes deletes
6. Updates checkpoint
7. Writes audit log

---

## Audit Logging

Each merge execution records:

- Start Time
- End Time
- Rows Inserted
- Rows Updated
- Rows Deleted
- Processing Duration
- Status
- Error Message

---

## Running the Platform

### Start Infrastructure

```bash
docker compose up -d
```

### Start Spark Streaming

```bash
spark-submit ...
```

### Execute Merge

```bash
python merge/merge_policy.py
```

### Trigger Airflow

Run the Airflow DAG or trigger it manually.

---

## Future Enhancements

- Schema Registry
- Kafka Monitoring
- Prometheus Metrics
- Grafana Dashboards
- Delta Lake Support
- Docker Compose Deployment
- Kubernetes Deployment

---

## Author

Developed as a real-time insurance data engineering platform demonstrating CDC, streaming analytics, and dimensional data warehousing using modern open-source technologies.
