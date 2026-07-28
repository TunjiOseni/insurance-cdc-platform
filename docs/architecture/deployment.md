# Deployment

## Infrastructure

- SQL Server
- Kafka
- ZooKeeper
- Debezium
- ClickHouse
- Spark
- Python
- Airflow

---

## Start Order

1. SQL Server
2. Kafka
3. Debezium
4. ClickHouse
5. Spark Streaming
6. Merge Engine
7. Airflow Scheduler

---

## Runtime

Spark runs continuously.

Merge Engine executes incrementally.

Airflow schedules orchestration.

---

## Failure Recovery

Spark

- Kafka Offset Recovery
- Checkpoint Recovery

Merge

- Offset Checkpoint

ClickHouse

- Immutable Event Storage
