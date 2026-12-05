from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version4 import configure_v4_partitioning, read_parquet_dataset


class Q1V4(BaseQuery):
    """Q1 (v4 Partitioning & Shuffle Control): Aggregation and filtering by currency/format."""

    query_name = "Q1"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v4: Ajustar spark.sql.shuffle.partitions (32/64/128 según tamaño) y AQE
        # antes de construir el plan para evitar 200 particiones de shuffle innecesarias
        # en una agregación de baja cardinalidad (~105 grupos).
        configure_v4_partitioning(self.spark, self.dataset_size)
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
