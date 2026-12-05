from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version2 import read_parquet_dataset


class Q2V2(BaseQuery):
    """Q2 (v2 Parquet): Join transactions with accounts before aggregating."""

    query_name = "Q2"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v2: Lectura de transacciones y cuentas desde Parquet en lugar de CSV.
        # Ambos orígenes conservan el esquema tipado en sus metadatos y permiten
        # column pruning (p. ej. ignorar Timestamp, Receiving Currency, Entity ID, etc.)
        # manteniendo exactamente la misma lógica de join que v1 para aislar el efecto
        # del formato de almacenamiento.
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
