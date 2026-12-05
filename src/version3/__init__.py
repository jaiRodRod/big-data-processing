from src.version2 import read_parquet_dataset

# Cambio v3: Se reutiliza la lectura desde Parquet introducida en v2.
# La mejora v3 se centra en la estrategia de joins (orden de agregación y broadcast).
__all__ = ["read_parquet_dataset"]
