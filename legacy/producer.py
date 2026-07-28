import json
import time
from decimal import Decimal

import pyodbc
from kafka import KafkaProducer

from state import get_last_policy_id, save_last_policy_id


SQL_SERVER = "172.29.32.1,1433"
SQL_DATABASE = "InsuranceDB"
SQL_USERNAME = "sa"
SQL_PASSWORD = "ok"

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "policy_created"


def create_sql_connection():
    connection_string = (
        "DRIVER={ODBC Driver 17 for SQL Server};"
        f"SERVER={SQL_SERVER};"
        f"DATABASE={SQL_DATABASE};"
        f"UID={SQL_USERNAME};"
        f"PWD={SQL_PASSWORD};"
        "Encrypt=no;"
        "TrustServerCertificate=yes;"
        "Connection Timeout=10;"
    )

    return pyodbc.connect(connection_string)


def create_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        acks="all",
        retries=3,
    )


def fetch_policies(connection, last_policy_id):
    query = """
        SELECT
            PolicyID,
            PolicyNumber,
            CustomerID,
            ProductID,
            AgentID,
            BranchID,
            PolicyStartDate,
            PolicyEndDate,
            PremiumAmount,
            PaymentFrequency,
            SumAssured,
            PolicyStatus,
            DateCreated,
            PolicyTermYears
        FROM dbo.Policy
        WHERE PolicyID > ?
        ORDER BY PolicyID;
    """

    cursor = connection.cursor()
    cursor.execute(query, last_policy_id)

    columns = [column[0] for column in cursor.description]

    for row in cursor:
        yield dict(zip(columns, row))


def serialize_policy(policy):
    serialized = {}

    for key, value in policy.items():
        if isinstance(value, Decimal):
            serialized[key] = float(value)
        elif hasattr(value, "isoformat"):
            serialized[key] = value.isoformat()
        else:
            serialized[key] = value

    return serialized


def main():
    sql_connection = None
    producer = None

    try:
        last_policy_id = get_last_policy_id()

        print(f"Last processed PolicyID: {last_policy_id}")

        sql_connection = create_sql_connection()
        producer = create_kafka_producer()

        sent_count = 0
        highest_policy_id = last_policy_id

        for policy in fetch_policies(
            sql_connection,
            last_policy_id,
        ):
            policy = serialize_policy(policy)

            metadata = producer.send(
                KAFKA_TOPIC,
                key=str(policy["PolicyID"]).encode("utf-8"),
                value=json.dumps(policy).encode("utf-8"),
            ).get(timeout=10)

            highest_policy_id = policy["PolicyID"]
            sent_count += 1

            print(
                f"Sent PolicyID {policy['PolicyID']} "
                f"to partition {metadata.partition}, "
                f"offset {metadata.offset}"
            )

            time.sleep(0.5)

        if sent_count == 0:
            print("No new policies found.")
        else:
            producer.flush()

            save_last_policy_id(highest_policy_id)

            print(
                f"\n{sent_count} policy records "
                f"published successfully."
            )
            print(
                f"Last processed PolicyID updated to "
                f"{highest_policy_id}."
            )

    except pyodbc.Error as error:
        print(f"SQL Server error: {error}")

    except Exception as error:
        print(f"Producer error: {error}")

    finally:
        if producer is not None:
            producer.flush()
            producer.close()

        if sql_connection is not None:
            sql_connection.close()


if __name__ == "__main__":
    main()
