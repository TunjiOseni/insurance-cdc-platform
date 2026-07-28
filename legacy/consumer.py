import json
from kafka import KafkaConsumer
from config import KAFKA_BROKER, TOPIC


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id="policy_consumer_group_v2",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    print(f"Listening for messages on topic: {TOPIC}")

    try:
        for message in consumer:
            key = (
                message.key.decode("utf-8")
                if message.key
                else None
            )

            raw_value = message.value.decode("utf-8")

            try:
                value = json.loads(raw_value)

            except json.JSONDecodeError:
                print(
                    f"Skipped invalid JSON: "
                    f"partition={message.partition}, "
                    f"offset={message.offset}, "
                    f"value={raw_value!r}"
                )
                continue

            print(
                f"Key={key}, "
                f"Partition={message.partition}, "
                f"Offset={message.offset}, "
                f"Value={value}"
            )

    except KeyboardInterrupt:
        print("\nConsumer stopped.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
