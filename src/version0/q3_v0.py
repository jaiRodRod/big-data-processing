from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.base_query import BaseQuery


class Q3V0(BaseQuery):
    """Q3 (v0 baseline): Temporal and sequence analysis per account using Window functions."""

    query_name = "Q3"

    def load_data(self) -> dict[str, DataFrame]:
        trans_df = self.spark.read.csv(
            str(self.dataset_size.transactions_path(self.data_dir)),
            header=True,
            inferSchema=True,
        ).toDF(
            "Timestamp",
            "From Bank",
            "From Account",
            "To Bank",
            "To Account",
            "Amount Received",
            "Receiving Currency",
            "Amount Paid",
            "Payment Currency",
            "Payment Format",
            "Is Laundering",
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
