from datetime import datetime

from clickhouse_client import get_client
from config import AUDIT_TABLE

client = get_client()


def insert_audit(
        inserted,
        updated,
        deleted,
        processed,
        duration,
        status,
        error=None):

     error = error or ""
     
     client.execute(
        f"""
        INSERT INTO {AUDIT_TABLE}
        (
            pipeline,
            run_time,
            inserted,
            updated,
            deleted,
            processed,
            duration_seconds,
            status,
            error_message
        )
        VALUES
        """,
        [
            (
                "policy_merge",
                datetime.now(),
                inserted,
                updated,
                deleted,
                processed,
                duration,
                status,
                error
            )
        ]
    )
