from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version4 import configure_v4_partitioning, read_parquet_dataset


class Q3V4(BaseQuery):
    """Q3 (v4 Partitioning): Window analysis with controlled shuffle partitions."""

    query_name = "Q3"

    def load_data(self) -> dict[str, DataFrame]:
        # Cambio v4: Configurar spark.sql.shuffle.partitions (32/64/128) y reducir
        # advisoryPartitionSizeInBytes a 32MB para evitar que AQE fusione particiones
        # en bloques demasiado grandes durante el shuffle por From Account y el Sort
        # previo a la ventana, controlando así el paralelismo y el spill.
        self.shuffle_partitions = configure_v4_partitioning(self.spark, self.dataset_size)
        trans_df = read_parquet_dataset(
            self.spark,
            self.dataset_size.transactions_parquet_path(self.data_dir),
        )
        return {"transactions": trans_df}

    def build_query(self, data: dict[str, DataFrame]) -> DataFrame:
        # Cambio v4: Reparticionado explícito por la clave de partición de la ventana
        # ("From Account") alineado con shuffle_partitions para garantizar distribución
        # homogénea y evitar intercambios redundantes antes del cálculo de Window.
        trans_df = data["transactions"].repartition(self.shuffle_partitions, "From Account")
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
