from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Cambio v1: Esquema explícito (StructType) para transacciones.
# Evita inferSchema=True (que requiere una pasada adicional sobre el CSV)
# y tipa Timestamp directamente como TimestampType.
TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("Timestamp", TimestampType(), nullable=True),
        StructField("From Bank", StringType(), nullable=True),
        StructField("From Account", StringType(), nullable=True),
        StructField("To Bank", StringType(), nullable=True),
        StructField("To Account", StringType(), nullable=True),
        StructField("Amount Received", DoubleType(), nullable=True),
        StructField("Receiving Currency", StringType(), nullable=True),
        StructField("Amount Paid", DoubleType(), nullable=True),
        StructField("Payment Currency", StringType(), nullable=True),
        StructField("Payment Format", StringType(), nullable=True),
        StructField("Is Laundering", IntegerType(), nullable=True),
    ]
)

# Cambio v1: Esquema explícito (StructType) para cuentas.
ACCOUNTS_SCHEMA = StructType(
    [
        StructField("Bank Name", StringType(), nullable=True),
        StructField("Bank ID", IntegerType(), nullable=True),
        StructField("Account Number", StringType(), nullable=True),
        StructField("Entity ID", StringType(), nullable=True),
        StructField("Entity Name", StringType(), nullable=True),
    ]
)

TIMESTAMP_FORMAT = "yyyy/MM/dd HH:mm"
