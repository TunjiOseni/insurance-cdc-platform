from clickhouse_client import get_client
from config import STREAM_TABLE
from models import PolicyEvent

client = get_client()


def get_new_events(last_partition, last_offset):

    sql = f"""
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
        PolicyTermYears,
        cdc_operation,
        partition,
        offset,
        ProcessingTimestamp
    FROM {STREAM_TABLE}
    WHERE
        (partition > {last_partition})
        OR
        (
            partition = {last_partition}
            AND offset > {last_offset}
        )
    ORDER BY
        partition,
        offset
    """

    rows = client.execute(sql)

    return [PolicyEvent(*row) for row in rows]
