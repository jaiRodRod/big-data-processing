from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.base_query import BaseQuery
from src.version5 import configure_v4_partitioning, read_parquet_dataset


class Q3V5(BaseQuery):
    """Q3 (v5 Window Optimization): Pruned, RowFrame-unified Window analysis per account."""

    query_name = "Q3"

    def load_data(self) -> dict[str, DataFrame]:
        configure_v4_partitioning(self.spark, self.dataset_size)
        trans_df = read_parquet_dataset(
            self.spark,
            self.dataset_size.transactions_parquet_path(self.data_dir),
        )
        return {"transactions": trans_df}

    def build_query(self, data: dict[str, DataFrame]) -> DataFrame:
        # Cambio v5 (1/3 — Column pruning previo al shuffle de Window):
        # En v0-v4, withColumn conservaba las 11 columnas originales de transacciones,
        # impidiendo el column pruning en Parquet y obligando a serializar y mover por
        # shuffle/sort las 11 columnas completas (~3 GB de shuffle write y ~1.8 GB de
        # spill en Medium). Proyectar solo las 3 columnas necesarias para la ventana
        # (From Account, Timestamp, Amount Paid) reduce drásticamente el ancho de fila
        # en FileScan, Exchange, Sort y el buffer de Window.
        trans_df = data["transactions"].select("From Account", "Timestamp", "Amount Paid")

        # Cambio v5 (2/3 — Eliminación de repartition(..., "From Account") explícito):
        # En v4, repartition(shuffle_partitions, "From Account") introducía un Exchange
        # con REPARTITION_BY_NUM que bloqueaba la coalescencia adaptativa de AQE.
        # Al omitirlo, el propio operador Window genera un Exchange ENSURE_REQUIREMENTS
        # por From Account usando spark.sql.shuffle.partitions (32/64/128) pero dejando
        # que AQE ajuste las particiones dinámicamente según el volumen real tras la poda.
        account_window = Window.partitionBy("From Account").orderBy("Timestamp")

        # Cambio v5 (3/3 — Marco RowFrame explícito para el acumulado):
        # Sin rowsBetween, F.sum(...).over(account_window) usa por defecto RangeFrame
        # (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), lo que obliga a Spark a
        # comparar valores de Timestamp para detectar empates y mantener un buffer de rango.
        # Definir un RowFrame explícito (unboundedPreceding, currentRow) unifica todas
        # las funciones de ventana bajo RowFrame en una única pasada incremental de Window.
        cumulative_window = account_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        rolling_window = account_window.rowsBetween(-4, 0)

        return (
            trans_df.withColumn("prev_amount_paid", F.lag("Amount Paid", 1).over(account_window))
            .withColumn(
                "amount_diff_from_prev",
                F.col("Amount Paid") - F.coalesce(F.col("prev_amount_paid"), F.lit(0.0)),
            )
            .withColumn("running_total_paid", F.sum("Amount Paid").over(cumulative_window))
            .withColumn("rolling_5tx_avg", F.avg("Amount Paid").over(rolling_window))
            .withColumn("tx_seq_num", F.row_number().over(account_window))
        )

    def execute(self, result_df: DataFrame) -> Any:
        result_df.write.format("noop").mode("overwrite").save()
