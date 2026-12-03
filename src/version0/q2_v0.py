from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery


class Q2V0(BaseQuery):
    """Q2 (v0 baseline): Join transactions with accounts before aggregating (no broadcast)."""

    query_name = "Q2"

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
        accounts_df = self.spark.read.csv(
            str(self.dataset_size.accounts_path(self.data_dir)),
            header=True,
            inferSchema=True,
        )
        return {"transactions": trans_df, "accounts": accounts_df}

    def build_query(self, data: dict[str, DataFrame]) -> DataFrame:
        trans_df = data["transactions"]
        accounts_df = data["accounts"]

        enriched_df = trans_df.join(
            accounts_df,
            trans_df["From Account"] == accounts_df["Account Number"],
            how="inner",
        )
        return (
            enriched_df.filter(F.col("Amount Paid") > 0)
            .groupBy("Bank Name", "Entity Name")
            .agg(
                F.count("*").alias("tx_count"),
                F.sum("Amount Paid").alias("total_amount_paid"),
                F.sum("Is Laundering").alias("laundering_count"),
            )
            .orderBy(F.desc("total_amount_paid"))
        )

    def execute(self, result_df: DataFrame) -> Any:
        result_df.write.format("noop").mode("overwrite").save()
