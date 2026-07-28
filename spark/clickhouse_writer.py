import os

from pyspark.sql import DataFrame


CLICKHOUSE_URL = os.getenv(
    "CLICKHOUSE_URL",
    "jdbc:clickhouse:http://127.0.0.1:8123/insurance_dw",
)

CLICKHOUSE_TABLE = "fact_policy_stream"
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "ok")


def write_to_clickhouse(batch_df: DataFrame, batch_id: int) -> None:
    """
    Write one Spark Structured Streaming micro-batch to ClickHouse.
    """

    if batch_df.limit(1).count() == 0:
        print(f"Batch {batch_id}: no records received.")
        return

    output_df = batch_df.select(
        "PolicyID",
        "PolicyNumber",
        "CustomerID",
        "ProductID",
        "AgentID",
        "BranchID",
        "PolicyStartDate",
        "PolicyEndDate",
        "PremiumAmount",
        "PaymentFrequency",
        "SumAssured",
        "PolicyStatus",
        "DateCreated",
        "PolicyTermYears",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "PolicyDurationDays",
        "ProcessingTimestamp",
        "cdc_operation"
    )

    record_count = output_df.count()

    print(
        f"Batch {batch_id}: writing "
        f"{record_count} records to ClickHouse."
    )

    (
        output_df.write
        .format("jdbc")
        .option("url", CLICKHOUSE_URL)
        .option("dbtable", CLICKHOUSE_TABLE)
        .option(
            "driver",
            "com.clickhouse.jdbc.ClickHouseDriver",
        )
        .option("user", CLICKHOUSE_USER)
        .option("password", CLICKHOUSE_PASSWORD)
        .mode("append")
        .save()
    )

    print(f"Batch {batch_id}: ClickHouse write completed.")
