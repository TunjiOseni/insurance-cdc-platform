# Data Flow

## Step 1

User inserts a policy into SQL Server.

↓

## Step 2

SQL Server CDC captures the transaction.

↓

## Step 3

Debezium publishes the event to Kafka.

↓

## Step 4

Spark Structured Streaming reads the event.

↓

## Step 5

Spark transforms the payload.

↓

## Step 6

Spark writes the event into

fact_policy_stream

↓

## Step 7

Python Merge Engine reads new events.

↓

## Step 8

Merge Engine updates the ClickHouse warehouse.

↓

## Step 9

Checkpoint is updated.

↓

## Step 10

Audit log is written.
