from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version2 import read_parquet_dataset


class Q1V2(BaseQuery):
    """Q1 (v2 Parquet): Aggregation and filtering by currency and payment format."""

    query_name = "Q1"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v2: Lectura desde Parquet preconvertido en lugar de CSV.
        # En Q1 solo se usan 4 de las 11 columnas (Amount Paid, Payment Currency,
        # Payment Format, Is Laundering), por lo que Spark aplica column pruning
        # y predicate pushdown (Amount Paid > 0) reduciendo drásticamente el I/O.
        trans_df = read_parquet_dataset(
            self.spark,
            self.dataset_size.transactions_parquet_path(self.data_dir),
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
