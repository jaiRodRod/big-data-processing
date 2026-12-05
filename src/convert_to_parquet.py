import argparse
import json
import time
from dataclasses import asdict, dataclass
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from src.code_runner import create_spark_session
from src.enums import DatasetSize
from src.version1 import ACCOUNTS_SCHEMA, TIMESTAMP_FORMAT, TRANSACTIONS_SCHEMA


@dataclass
class TableConversionResult:
    """Conversion timing and disk-size metrics for a single table."""

    table_name: str
    dataset_size: str
    csv_path: str
    parquet_path: str
    csv_size_mb: float
    parquet_size_mb: float
    compression_ratio: float
    conversion_time_s: float


def _path_size_bytes(path: Path) -> int:
    """Return total size in bytes of a file or directory."""
    if path.is_file():
        return path.stat().st_size
    if path.is_dir():
        return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
    return 0


def _convert_table(
    spark: SparkSession,
    table_name: str,
    dataset_size: DatasetSize,
    csv_path: Path,
    parquet_path: Path,
    schema: StructType,
    timestamp_format: str | None = None,
) -> TableConversionResult:
    """Read a CSV with explicit schema and persist it as Parquet (Snappy)."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"Source CSV file not found: {csv_path}")

    parquet_path.parent.mkdir(parents=True, exist_ok=True)

    t_start = time.perf_counter()
    reader = spark.read.option("header", True).schema(schema)
    if timestamp_format is not None:
        reader = reader.option("timestampFormat", timestamp_format)
    df = reader.csv(str(csv_path))

    # Cambio v2: Persistencia en formato columnar Parquet (compresión Snappy por defecto)
    # conservando el esquema explícito y tipos nativos (p. ej. TimestampType) en el footer.
    df.write.mode("overwrite").parquet(str(parquet_path))
    conversion_time = time.perf_counter() - t_start

    csv_bytes = _path_size_bytes(csv_path)
    parquet_bytes = _path_size_bytes(parquet_path)
    ratio = (csv_bytes / parquet_bytes) if parquet_bytes > 0 else 0.0

    return TableConversionResult(
        table_name=table_name,
        dataset_size=dataset_size.value,
        csv_path=str(csv_path),
        parquet_path=str(parquet_path),
        csv_size_mb=csv_bytes / (1024 * 1024),
        parquet_size_mb=parquet_bytes / (1024 * 1024),
        compression_ratio=ratio,
        conversion_time_s=conversion_time,
    )


def convert_dataset(
    dataset_size: DatasetSize,
    data_dir: Path = Path("data"),
    output_dir: Path | None = Path("results"),
    log_level: str = "ERROR",
) -> list[TableConversionResult]:
    """Convert transactions and accounts CSVs to Parquet for the given dataset size."""
    spark = create_spark_session(
        f"IBM-AML-Parquet-Convert-{dataset_size.value}",
        log_level=log_level,
    )
    try:
        results = [
            _convert_table(
                spark=spark,
                table_name="transactions",
                dataset_size=dataset_size,
                csv_path=dataset_size.transactions_path(data_dir),
                parquet_path=dataset_size.transactions_parquet_path(data_dir),
                schema=TRANSACTIONS_SCHEMA,
                timestamp_format=TIMESTAMP_FORMAT,
            ),
            _convert_table(
                spark=spark,
                table_name="accounts",
                dataset_size=dataset_size,
                csv_path=dataset_size.accounts_path(data_dir),
                parquet_path=dataset_size.accounts_parquet_path(data_dir),
                schema=ACCOUNTS_SCHEMA,
            ),
        ]
    finally:
        spark.stop()

    _print_conversion_summary(results)

    if output_dir is not None:
        output_dir.mkdir(parents=True, exist_ok=True)
        out_file = output_dir / f"parquet_conversion_{dataset_size.value}.json"
        out_file.write_text(
            json.dumps([asdict(r) for r in results], indent=2),
            encoding="utf-8",
        )
        print(f"\nSaved conversion metrics to {out_file}")

    return results


def _print_conversion_summary(results: list[TableConversionResult]) -> None:
    """Print a formatted table of CSV -> Parquet conversion metrics."""
    print("\n=== CSV -> Parquet Conversion Summary ===")
    header = (
        f"{'Size':<8} {'Table':<14} {'CSV (MB)':>10} {'Parquet (MB)':>13} "
        f"{'Ratio':>8} {'Time (s)':>10}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r.dataset_size:<8} {r.table_name:<14} {r.csv_size_mb:>10.2f} "
            f"{r.parquet_size_mb:>13.2f} {r.compression_ratio:>7.2f}x {r.conversion_time_s:>10.4f}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Convert IBM AML CSV files to Parquet format (used by v2+)."
    )
    parser.add_argument(
        "--size",
        type=DatasetSize,
        choices=list(DatasetSize),
        required=True,
        help="Dataset size to convert (Small, Medium, Large).",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Directory containing the dataset files (default: data).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("results"),
        help="Directory to write conversion metrics JSON (default: results).",
    )
    parser.add_argument(
        "--log-level",
        default="ERROR",
        choices=["ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN"],
        help="Spark log level (default: ERROR).",
    )
    args = parser.parse_args()
    convert_dataset(
        dataset_size=args.size,
        data_dir=args.data_dir,
        output_dir=args.output_dir,
        log_level=args.log_level,
    )


if __name__ == "__main__":
    main()
