from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


# Cambio v2: Lectura desde formato columnar Parquet en lugar de CSV.
# El esquema (StructType y TimestampType) ya viene almacenado en el footer
# de los ficheros Parquet, por lo que no es necesario re-especificar schema ni
# timestampFormat en cada lectura. Además, Parquet habilita compresión (Snappy),
# column pruning (leer solo las columnas referenciadas por cada consulta) y
# predicate pushdown (filtrar row groups mediante estadísticas min/max).
def read_parquet_dataset(spark: SparkSession, path: Path) -> DataFrame:
    """Read a Parquet dataset, raising a clear error if it has not been generated yet."""
    if not path.exists():
        raise FileNotFoundError(
            f"Parquet dataset not found at '{path}'. "
            "Run 'just convert-parquet <Size>' or 'src/convert_to_parquet.py' first."
        )
    return spark.read.parquet(str(path))
