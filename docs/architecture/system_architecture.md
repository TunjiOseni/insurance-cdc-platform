# Insurance CDC Platform Architecture

## Overview

The Insurance CDC Platform captures transactional changes from Microsoft SQL Server and propagates them to a ClickHouse dimensional warehouse in near real-time.

---

## High-Level Architecture

```text
                    SQL Server
                         │
               SQL Server CDC Enabled
                         │
                         ▼
              Debezium SQL Connector
                         │
                         ▼
                  Apache Kafka Topic
                         │
                         ▼
            Spark Structured Streaming
                         │
                         ▼
            ClickHouse Landing Table
           (fact_policy_stream)
                         │
                         ▼
              Python Merge Engine
                         │
         ┌───────────────┴───────────────┐
         ▼                               ▼
Dimension Tables                  Fact Tables
         │                               │
         └───────────────┬───────────────┘
                         ▼
                 ClickHouse Warehouse
                         │
                         ▼
                    Apache Airflow
```

---

## Components

### SQL Server

Operational insurance database.

Produces:

- Inserts
- Updates
- Deletes

---

### Debezium

Captures SQL Server CDC logs and converts them into Kafka events.

Supported operations:

- Snapshot (r)
- Create (c)
- Update (u)
- Delete (d)

---

### Apache Kafka

Acts as the event streaming backbone.

Topic example:

insurance.InsuranceDB.dbo.Policy

---

### Spark Structured Streaming

Consumes Kafka events continuously.

Responsibilities:

- Parse Debezium JSON
- Flatten payload
- Transform dates
- Standardize values
- Write Landing Table

---

### Landing Table

```
fact_policy_stream
```

Stores raw CDC events.

Contains

- Kafka Partition
- Kafka Offset
- CDC Operation
- Processing Timestamp

---

### Merge Engine

Python application responsible for

- Reading checkpoint
- Incremental processing
- Insert handling
- Update handling
- Soft delete handling
- Audit logging

---

### ClickHouse Warehouse

Final analytical warehouse.

Contains:

- Fact Tables
- Dimension Tables
- Audit Tables
- Control Tables

---

### Airflow

Schedules

- Merge Job
- Quality Checks
- Monitoring
- Daily ETL
