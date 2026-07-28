import os
import sys

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(CURRENT_DIR)

if CURRENT_DIR not in sys.path:
    sys.path.insert(0, CURRENT_DIR)

from clickhouse_writer import write_to_clickhouse
from kafka_reader import create_spark_session, read_kafka_stream
from transformer import transform_policy_stream


CHECKPOINT_LOCATION = os.path.join(
    PROJECT_DIR,
    "checkpoints",
    "policy_debezium_clickhouse_test",
)


def main() -> None:
    spark = create_spark_session()

    try:
        kafka_df = read_kafka_stream(spark)
        valid_policy_df = transform_policy_stream(kafka_df)

        valid_policy_df.printSchema()

        valid_policy_df.writeStream \
                .format("console") \
                .outputMode("append") \
                .option("truncate", "false") \
                .start()

        query = (
            valid_policy_df.writeStream
            .foreachBatch(write_to_clickhouse)
            .outputMode("append")
            .option(
                "checkpointLocation",
                CHECKPOINT_LOCATION,
            )
            .trigger(processingTime="10 seconds")
            .start()
        )

        print(
            "Spark is streaming Debezium policy events "
            "from Kafka into ClickHouse."
        )

        query.awaitTermination()

    except KeyboardInterrupt:
        print("\nStopping Spark streaming job...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
