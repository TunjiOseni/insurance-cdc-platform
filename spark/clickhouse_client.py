import clickhouse_connect

from config import CLICKHOUSE


def get_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE["host"],
        port=CLICKHOUSE["port"],
        username=CLICKHOUSE["username"],
        password=CLICKHOUSE["password"],
        database=CLICKHOUSE["database"],
    )

def delete_policy(client, policy_id):
    client.command(f"""
        ALTER TABLE insurance_dw.fact_policy
        DELETE WHERE PolicyID = {policy_id}
    """)

