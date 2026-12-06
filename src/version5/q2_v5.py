from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version5 import configure_v4_partitioning, read_parquet_dataset


class Q2V5(BaseQuery):
    """Q2 (v5 Window Optimization): Pre-aggregation + broadcast join with tuned shuffle."""

    query_name = "Q2"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v5: Q2 no utiliza funciones de ventana (Window), por lo que mantiene
        # intacta la estrategia de pre-agregación + broadcast join (v3) y el control
        # de particiones/AQE (v4).
        configure_v4_partitioning(self.spark, self.dataset_size)
        trans_df = read_parquet_dataset(
            self.spark,
            self.dataset_size.transactions_parquet_path(self.data_dir),
        )
        accounts_df = read_parquet_dataset(
            self.spark,
            self.dataset_size.accounts_parquet_path(self.data_dir),
        )
        return {"transactions": trans_df, "accounts": accounts_df}

    def build_query(self, data: dict[str, DataFrame]) -> DataFrame:
        trans_df = data["transactions"]
        accounts_df = data["accounts"]

        agg_trans_df = (
            trans_df.filter(F.col("Amount Paid") > 0)
            .groupBy("From Account")
            .agg(
                F.count("*").alias("tx_count"),
                F.sum("Amount Paid").alias("total_amount_paid"),
                F.sum("Is Laundering").alias("laundering_count"),
            )
        )

        accounts_projected = accounts_df.select("Account Number", "Bank Name", "Entity Name")
        enriched_df = agg_trans_df.join(
            F.broadcast(accounts_projected),
            agg_trans_df["From Account"] == accounts_projected["Account Number"],
            how="inner",
        )

        return (
            enriched_df.groupBy("Bank Name", "Entity Name")
            .agg(
                F.sum("tx_count").alias("tx_count"),
                F.sum("total_amount_paid").alias("total_amount_paid"),
                F.sum("laundering_count").alias("laundering_count"),
            )
            .orderBy(F.desc("total_amount_paid"))
        )

    def execute(self, result_df: DataFrame) -> Any:
        result_df.write.format("noop").mode("overwrite").save()
