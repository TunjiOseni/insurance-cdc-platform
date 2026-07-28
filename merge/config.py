# Kafka
KAFKA_TOPIC = "insurance.InsuranceDB.dbo.Policy"

# ClickHouse
CLICKHOUSE_HOST = "localhost"
CLICKHOUSE_PORT = 9000
CLICKHOUSE_DATABASE = "insurance_dw"


SOURCE_TABLE = "insurance_dw.fact_policy_stream"
TARGET_TABLE = "insurance_dw.fact_policy"
CONTROL_TABLE = "insurance_dw.etl_control"
AUDIT_TABLE = "insurance_dw.etl_audit"
STREAM_TABLE = "insurance_dw.fact_policy_stream"

# pipeline
PIPELINE_NAME = "policy_merge"

# Batch
BATCH_SIZE = 10000

# Retry
MAX_RETRIES = 3
RETRY_DELAY = 5
