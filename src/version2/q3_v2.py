from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version2 import read_parquet_dataset


class Q3V2(BaseQuery):
    """Q3 (v2 Parquet): Temporal and sequence analysis per account using Window functions."""

    query_name = "Q3"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v2: Lectura desde Parquet en lugar de CSV.
        # Timestamp ya está almacenado en formato binario nativo (TimestampType),
        # evitando el parseo de cadenas en cada ejecución, y Spark solo lee las
        # columnas necesarias para la ventana (From Account, Timestamp, Amount Paid).
        trans_df = read_parquet_dataset(
            self.spark,
            self.dataset_size.transactions_parquet_path(self.data_dir),
        )
        return {"transactions": trans_df}

    def build_query(self, data: dict[str, DataFrame]) -> DataFrame:
        trans_df = data["transactions"]
        account_window = Window.partitionBy("From Account").orderBy("Timestamp")
        rolling_window = account_window.rowsBetween(-4, 0)

        return (
            trans_df.withColumn("prev_amount_paid", F.lag("Amount Paid", 1).over(account_window))
            .withColumn(
                "amount_diff_from_prev",
                F.col("Amount Paid") - F.coalesce(F.col("prev_amount_paid"), F.lit(0.0)),
            )
            .withColumn("running_total_paid", F.sum("Amount Paid").over(account_window))
            .withColumn("rolling_5tx_avg", F.avg("Amount Paid").over(rolling_window))
            .withColumn("tx_seq_num", F.row_number().over(account_window))
        )

    def execute(self, result_df: DataFrame) -> Any:
        result_df.write.format("noop").mode("overwrite").save()
