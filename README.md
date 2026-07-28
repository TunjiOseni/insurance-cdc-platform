# Insurance CDC Platform

A real-time Change Data Capture (CDC) platform that streams policy data from Microsoft SQL Server into a ClickHouse data warehouse using Debezium, Apache Kafka, Spark Structured Streaming, and Python.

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

| Technology | Purpose |
|------------|---------|
| SQL Server | Source OLTP Database |
| Debezium | Change Data Capture |
| Apache Kafka | Event Streaming |
| Apache Spark | Stream Processing |
| ClickHouse | Data Warehouse |
| Python | Merge Engine |
| Apache Airflow | Workflow Orchestration |
| Docker | Infrastructure |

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
```

---

## Features

- Real-time CDC using Debezium
- Kafka event streaming
- Spark Structured Streaming
- ClickHouse landing tables
- Python merge engine
- Insert processing
- Update processing
- Soft delete support
- Incremental checkpointing
- Audit logging
- Airflow scheduling
- Star schema loading

---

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
