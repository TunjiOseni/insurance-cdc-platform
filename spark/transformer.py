from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from schemas import debezium_schema

print(">>> TRANSFORMER VERSION 2 LOADED <<<")

def transform_policy_stream(kafka_df: DataFrame) -> DataFrame:
    parsed_df = kafka_df.select(
        F.from_json(
            F.col("value").cast("string"),
            debezium_schema,
        ).alias("event"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )

    (
    parsed_df
    .select(
        F.col("event.payload.op").alias("op"),
        F.col("event.payload.before.PolicyID").alias("before_id"),
        F.col("event.payload.after.PolicyID").alias("after_id"),
        F.col("offset")
    )
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .start()
)


    parsed_df.select("event.payload.op").writeStream \
    .format("console") \
    .outputMode("append") \
    .start()

    debug_query = (
    parsed_df
    .select(
        F.col("event.payload.op").alias("op"),
        F.col("event.payload.before.PolicyID").alias("before_id"),
        F.col("event.payload.after.PolicyID").alias("after_id"),
        F.col("offset")
    )
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .start()
)

    flattened_df = (
    parsed_df
    .filter(F.col("event.payload").isNotNull())
    .filter(F.col("event.payload.op").isin("r", "c", "u", "d"))
    .withColumn(
        "record",
        F.when(
            F.col("event.payload.op") == "d",
            F.col("event.payload.before")
        ).otherwise(
            F.col("event.payload.after")
        )
    )
    .filter(F.col("record").isNotNull())
    .select(
        "record.*",
        F.col("event.payload.op").alias("cdc_operation"),
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
    )
)


    transformed_df = (
    flattened_df
    .withColumn(
        "PolicyStartDate",
        F.date_add(
            F.lit("1970-01-01").cast("date"),
            F.col("PolicyStartDate")
        )
    )
    .withColumn(
        "PolicyEndDate",
        F.date_add(
            F.lit("1970-01-01").cast("date"),
            F.col("PolicyEndDate")
        )
    )
    .withColumn(
        "DateCreated",
        F.timestamp_millis(F.col("DateCreated"))
    )
        .withColumn(
            "PolicyStatus",
            F.upper(F.trim(F.col("PolicyStatus")))
        )
        .withColumn(
            "PaymentFrequency",
            F.initcap(F.trim(F.col("PaymentFrequency")))
        )
        .withColumn(
            "PolicyDurationDays",
            F.datediff(
                F.col("PolicyEndDate"),
                F.col("PolicyStartDate")
            )
        )
        .withColumn(
            "ProcessingTimestamp",
            F.current_timestamp()
        )
    )

    return transformed_df
