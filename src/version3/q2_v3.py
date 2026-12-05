from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version3 import read_parquet_dataset


class Q2V3(BaseQuery):
    """Q2 (v3 Join Strategy): Pre-aggregate transactions by account, then broadcast join."""

    query_name = "Q2"

    def load_data(self) -> dict[str, DataFrame]:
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

        # Cambio v3 (1/3 — Orden del join / pre-agregación):
        # En v0-v2 se hacía primero el join de todas las transacciones con accounts y
        # después el groupBy. Aquí filtramos y pre-agregamos primero las transacciones
        # por "From Account" para reducir drásticamente el volumen de filas antes del cruce.
        agg_trans_df = (
            trans_df.filter(F.col("Amount Paid") > 0)
            .groupBy("From Account")
            .agg(
                F.count("*").alias("tx_count"),
                F.sum("Amount Paid").alias("total_amount_paid"),
                F.sum("Is Laundering").alias("laundering_count"),
            )
        )

        # Cambio v3 (2/3 — Broadcast join + proyección mínima de columnas):
        # En Medium/Large, accounts supera el umbral por defecto de autoBroadcastJoinThreshold
        # (10 MB) y Spark elegía SortMergeJoin (doble shuffle + sort). Forzamos F.broadcast()
        # proyectando solo las 3 columnas necesarias para convertirlo en BroadcastHashJoin
        # sin shuffle ni ordenación en el join.
        accounts_projected = accounts_df.select("Account Number", "Bank Name", "Entity Name")
        enriched_df = agg_trans_df.join(
            F.broadcast(accounts_projected),
            agg_trans_df["From Account"] == accounts_projected["Account Number"],
            how="inner",
        )

        # Cambio v3 (3/3 — Re-agregación final por entidad y banco):
        # Dado que un mismo (Bank Name, Entity Name) puede tener múltiples cuentas,
        # consolidamos los parciales pre-agregados tras el broadcast join.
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
