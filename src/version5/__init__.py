from src.version4 import configure_v4_partitioning, read_parquet_dataset

# Cambio v5: Reutiliza la configuración de particionado y lectura Parquet de v4.
# La etapa v5 centra sus mejoras en la optimización de funciones de ventana (Window)
# de Q3 (proyección previa de columnas, marco RowFrame explícito y eliminación del
# reparticionado rígido REPARTITION_BY_NUM para permitir coalescencia AQE).
__all__ = ["configure_v4_partitioning", "read_parquet_dataset"]
