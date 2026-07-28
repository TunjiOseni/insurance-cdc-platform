from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
)

policy_schema = StructType([
    StructField("policy_id", IntegerType(), True),
    StructField("customer", StringType(), True),
    StructField("premium", IntegerType(), True),
    StructField("status", StringType(), True),
])



KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "policy_created"
CHECKPOINT_LOCATION = "/home/tijay/kafka-python/checkpoints/kafka_console"


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("KafkaPolicyStreaming")
        .master("local[*]")
        .getOrCreate()
    )


def main() -> None:
    spark = create_spark_session()

    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    json_df = kafka_stream.select(
    F.from_json(
        F.col("value").cast("string"),
        policy_schema
    ).alias("policy")
)

    output_stream = json_df.select(
    "policy.policy_id",
    "policy.customer",
    "policy.premium",
    "policy.status",
)


    query = (
        output_stream.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .start()
    )

    print(f"Reading events from Kafka topic: {KAFKA_TOPIC}")

    query.awaitTermination()


if __name__ == "__main__":
    main()
