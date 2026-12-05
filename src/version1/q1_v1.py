from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version1 import TIMESTAMP_FORMAT, TRANSACTIONS_SCHEMA


class Q1V1(BaseQuery):
    """Q1 (v1 explicit schema): Aggregation and filtering by currency and payment format."""

    query_name = "Q1"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v1: Lectura con esquema explícito (schema=TRANSACTIONS_SCHEMA)
        # en lugar de inferSchema=True, y formato de timestamp explícito.
        # Además, los nombres de columna ya vienen en el StructType, evitando .toDF(...).
        trans_df = self.spark.read.csv(
            str(self.dataset_size.transactions_path(self.data_dir)),
            header=True,
            schema=TRANSACTIONS_SCHEMA,
            timestampFormat=TIMESTAMP_FORMAT,
        )
        return {"transactions": trans_df}

    def build_query(self, data: dict[str, DataFrame]) -> DataFrame:
        trans_df = data["transactions"]
        return (
            trans_df.filter(F.col("Amount Paid") > 0)
            .groupBy("Payment Currency", "Payment Format")
            .agg(
                F.count("*").alias("tx_count"),
                F.sum("Amount Paid").alias("total_amount_paid"),
                F.avg("Amount Paid").alias("avg_amount_paid"),
                F.sum(F.when(F.col("Is Laundering") == 1, 1).otherwise(0)).alias(
                    "laundering_count"
                ),
                F.sum(
                    F.when(F.col("Is Laundering") == 1, F.col("Amount Paid")).otherwise(0.0)
                ).alias("laundering_amount"),
            )
            .orderBy(F.desc("total_amount_paid"))
        )

    def execute(self, result_df: DataFrame) -> Any:
        result_df.write.format("noop").mode("overwrite").save()
