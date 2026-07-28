# merge/checkpoint.py

from clickhouse_client import get_client
from config import PIPELINE_NAME, CONTROL_TABLE


def get_checkpoint():
    """
    Get the latest checkpoint.
    Returns:
        (partition, offset)
    """
    client = get_client()

    sql = f"""
        SELECT
            last_partition,
            last_offset
        FROM {CONTROL_TABLE}
        WHERE pipeline = '{PIPELINE_NAME}'
        ORDER BY last_run DESC
        LIMIT 1
    """

    rows = client.execute(sql)

    if rows:
        return rows[0]

    return (0, -1)


def save_checkpoint(partition, offset, rows_processed, status="SUCCESS"):
    """
    Insert a new checkpoint.
    """

    client = get_client()

    client.execute(
        f"""
        INSERT INTO {CONTROL_TABLE}
        (
            pipeline,
            last_partition,
            last_offset,
            status,
            rows_processed
        )
        VALUES
        """,
        [
            (
                PIPELINE_NAME,
                partition,
                offset,
                status,
                rows_processed,
            )
        ],
    )
