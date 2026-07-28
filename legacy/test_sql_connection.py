import pyodbc

connection_string = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=172.29.32.1,1433;"
    "DATABASE=InsuranceDB;"
    "UID=sa;"
    "PWD=ok;"
    "TrustServerCertificate=yes;"
    "Encrypt=no;"
)

conn = pyodbc.connect(connection_string)

cursor = conn.cursor()

cursor.execute("""
SELECT TOP 5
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
ORDER BY PolicyID
""")

rows = cursor.fetchall()

for row in rows:
    print(row)

conn.close()
