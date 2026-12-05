from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version1 import ACCOUNTS_SCHEMA, TIMESTAMP_FORMAT, TRANSACTIONS_SCHEMA


class Q2V1(BaseQuery):
    """Q2 (v1 explicit schema): Join transactions with accounts before aggregating."""

    query_name = "Q2"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v1: Lectura de transacciones y cuentas con esquema explícito
        # (TRANSACTIONS_SCHEMA y ACCOUNTS_SCHEMA) en lugar de inferSchema=True.
        # Se especifica timestampFormat para parsear TimestampType directamente.
        trans_df = self.spark.read.csv(
            str(self.dataset_size.transactions_path(self.data_dir)),
            header=True,
            schema=TRANSACTIONS_SCHEMA,
            timestampFormat=TIMESTAMP_FORMAT,
        )
        accounts_df = self.spark.read.csv(
            str(self.dataset_size.accounts_path(self.data_dir)),
            header=True,
            schema=ACCOUNTS_SCHEMA,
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
