from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
    LongType,
)


policy_schema = StructType([
    StructField("PolicyID", IntegerType(), True),
    StructField("PolicyNumber", StringType(), True),
    StructField("CustomerID", IntegerType(), True),
    StructField("ProductID", IntegerType(), True),
    StructField("AgentID", IntegerType(), True),
    StructField("BranchID", IntegerType(), True),

    # Debezium SQL Server DATE:
    # number of days since 1970-01-01
    StructField("PolicyStartDate", IntegerType(), True),
    StructField("PolicyEndDate", IntegerType(), True),

    StructField("PremiumAmount", DoubleType(), True),
    StructField("PaymentFrequency", StringType(), True),
    StructField("SumAssured", DoubleType(), True),
    StructField("PolicyStatus", StringType(), True),

    # Debezium datetime/timestamp epoch value
    StructField("DateCreated", LongType(), True),

    StructField("PolicyTermYears", IntegerType(), True),
])


payload_schema = StructType([
    StructField("before", policy_schema, True),
    StructField("after", policy_schema, True),
    StructField("op", StringType(), True),
    StructField("ts_ms", LongType(), True),
])


debezium_schema = StructType([
    StructField("payload", payload_schema, True),
])
