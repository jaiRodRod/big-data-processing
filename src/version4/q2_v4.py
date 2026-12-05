from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version4 import configure_v4_partitioning, read_parquet_dataset


class Q2V4(BaseQuery):
    """Q2 (v4 Partitioning): Pre-aggregation + broadcast join with tuned shuffle."""

    query_name = "Q2"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v4: Ajustar spark.sql.shuffle.partitions (32/64/128) y AQE para reducir
        # el número de tareas de shuffle en la pre-agregación por From Account y en la
        # consolidación por (Bank Name, Entity Name) respecto al valor por defecto de 200.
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
