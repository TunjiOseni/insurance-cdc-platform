from clickhouse_client import get_client
from config import TARGET_TABLE
from datetime import datetime

client = get_client()


def insert_fact_policy(events):

    if not events:
        return

    sql = f"""
    INSERT INTO {TARGET_TABLE}
    (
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
        CustomerKey,
        ProductKey,
        AgentKey,
        BranchKey,
        PolicyKey,
        IsDeleted,
        ProcessingTimestamp
    )
    VALUES
    """

    rows = []

    for event in events:

        rows.append(
            (
                event.PolicyID,
                event.PolicyNumber,
                event.CustomerID,
                event.ProductID,
                event.AgentID,
                event.BranchID,
                event.PolicyStartDate,
                event.PolicyEndDate,
                event.PremiumAmount,
                event.PaymentFrequency,
                event.SumAssured,
                event.PolicyStatus,
                event.DateCreated,
                event.PolicyTermYears,
                None,
                None,
                None,
                None,
                event.PolicyID,
                0,              #IsDeleted
                event.ProcessingTimestamp,
            )
        )

    from datetime import datetime


def soft_delete_policy(event):

    sql = """
    INSERT INTO insurance_dw.fact_policy
    (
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
        CustomerKey,
        ProductKey,
        AgentKey,
        BranchKey,
        PolicyKey,
        IsDeleted,
        ProcessingTimestamp
    )
    VALUES
    """

    row = (
        event.PolicyID,
        event.PolicyNumber,
        event.CustomerID,
        event.ProductID,
        event.AgentID,
        event.BranchID,
        event.PolicyStartDate,
        event.PolicyEndDate,
        event.PremiumAmount,
        event.PaymentFrequency,
        event.SumAssured,
        event.PolicyStatus,
        event.DateCreated,
        event.PolicyTermYears,
        None,
        None,
        None,
        None,
        event.PolicyID,
        1,
        datetime.now()
    )

    client.execute(sql, [row])
