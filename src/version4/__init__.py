from pyspark.sql import SparkSession

from src.enums import DatasetSize
from src.version2 import read_parquet_dataset

# Cambio v4: Configuración centralizada de particionado y control de shuffle.
# En v0-v3 Spark usaba el valor por defecto spark.sql.shuffle.partitions=200 y
# advisoryPartitionSizeInBytes=64MB, lo que generaba exceso de tareas pequeñas en
# Q1/Q2 (p. ej. 460 tareas en Q2 Medium) y particiones demasiado grandes tras
# coalescencia en Q3 (provocando spill a memoria y disco).
_SHUFFLE_PARTITIONS_BY_SIZE: dict[DatasetSize, int] = {
    DatasetSize.SMALL: 32,
    DatasetSize.MEDIUM: 64,
    DatasetSize.LARGE: 128,
}


def configure_v4_partitioning(spark: SparkSession, dataset_size: DatasetSize) -> int:
    """Tune Spark shuffle partitions and AQE parameters for the given dataset size."""
    shuffle_partitions = _SHUFFLE_PARTITIONS_BY_SIZE[dataset_size]
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    # Cambio v4: Reducir el tamaño objetivo de partición AQE de 64MB a 32MB para
    # equilibrar paralelismo en 16 cores y mitigar el spill en ordenaciones/ventanas.
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "32m")
    return shuffle_partitions


__all__ = ["configure_v4_partitioning", "read_parquet_dataset"]
