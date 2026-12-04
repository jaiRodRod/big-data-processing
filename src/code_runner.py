import argparse
import importlib
import inspect
import time
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from src.base_query import BaseQuery
from src.enums import DatasetSize, Version


@dataclass
class BenchmarkResult:
    """Timing and execution outcome for a single query benchmark."""

    query_name: str
    version: Version
    dataset_size: DatasetSize
    load_time_s: float = 0.0
    query_time_s: float = 0.0
    total_time_s: float = 0.0
    status: str = "ok"
    error: str | None = None


def create_spark_session(app_name: str, log_level: str = "ERROR") -> SparkSession:
    """Create a local SparkSession for running benchmarks."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(log_level)
    return spark


def discover_queries(version: Version, src_dir: Path = Path("src")) -> list[type[BaseQuery]]:
    """Discover and return all concrete BaseQuery subclasses for the given version."""
    version_dir = src_dir / version.package_name
    if not version_dir.is_dir():
        raise FileNotFoundError(f"Version directory not found: {version_dir}")

    pattern = f"q*_v{version.number}.py"
    module_files = sorted(version_dir.glob(pattern))
    if not module_files:
        raise FileNotFoundError(f"No query files matching '{pattern}' found in {version_dir}")

    query_classes: list[type[BaseQuery]] = []
    for file_path in module_files:
        module_name = f"src.{version.package_name}.{file_path.stem}"
        module = importlib.import_module(module_name)

        for _, obj in inspect.getmembers(module, inspect.isclass):
            if (
                issubclass(obj, BaseQuery)
                and obj is not BaseQuery
                and obj.__module__ == module.__name__
            ):
                query_classes.append(obj)

    return query_classes


def _benchmark_single_query(
    query_cls: type[BaseQuery],
    spark: SparkSession,
    version: Version,
    dataset_size: DatasetSize,
    data_dir: Path,
) -> BenchmarkResult:
    """Instantiate and benchmark one query class."""
    query = query_cls(
        spark=spark,
        version=version,
        dataset_size=dataset_size,
        data_dir=data_dir,
    )
    t_start = time.perf_counter()
    try:
        t_load_start = time.perf_counter()
        data = query.load_data()
        t_load_end = time.perf_counter()

        t_query_start = time.perf_counter()
        result_df = query.build_query(data)
        query.execute(result_df)
        t_query_end = time.perf_counter()

        load_time = t_load_end - t_load_start
        query_time = t_query_end - t_query_start
        return BenchmarkResult(
            query_name=query.query_name,
            version=version,
            dataset_size=dataset_size,
            load_time_s=load_time,
            query_time_s=query_time,
            total_time_s=t_query_end - t_start,
            status="ok",
        )
    except NotImplementedError as exc:
        return BenchmarkResult(
            query_name=query.query_name,
            version=version,
            dataset_size=dataset_size,
            status="not_implemented",
            error=str(exc) or "Not implemented",
        )
    except Exception as exc:
        return BenchmarkResult(
            query_name=query.query_name,
            version=version,
            dataset_size=dataset_size,
            total_time_s=time.perf_counter() - t_start,
            status="error",
            error=str(exc),
        )


def _print_summary(results: list[BenchmarkResult]) -> None:
    """Print a formatted summary table of benchmark results."""
    print("\n=== Benchmark Summary ===")
    header = (
        f"{'Query':<8} {'Version':<8} {'Size':<8} "
        f"{'Load (s)':>10} {'Query (s)':>10} {'Total (s)':>10}  {'Status'}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        status_text = r.status if r.error is None else f"{r.status}: {r.error}"
        print(
            f"{r.query_name:<8} {r.version.value:<8} {r.dataset_size.value:<8} "
            f"{r.load_time_s:>10.4f} {r.query_time_s:>10.4f} {r.total_time_s:>10.4f}  {status_text}"
        )


def run_benchmarks(
    version: Version,
    dataset_size: DatasetSize,
    data_dir: Path = Path("data"),
    log_level: str = "ERROR",
) -> list[BenchmarkResult]:
    """Run and benchmark all qN queries for the specified version and dataset size."""
    query_classes = discover_queries(version)
    spark = create_spark_session(
        f"IBM-AML-{version.value}-{dataset_size.value}",
        log_level=log_level,
    )
    results: list[BenchmarkResult] = []

    try:
        for query_cls in query_classes:
            result = _benchmark_single_query(
                query_cls=query_cls,
                spark=spark,
                version=version,
                dataset_size=dataset_size,
                data_dir=data_dir,
            )
            results.append(result)
    finally:
        spark.stop()

    _print_summary(results)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run and benchmark Spark queries for a version.")
    parser.add_argument(
        "--version",
        type=Version,
        choices=list(Version),
        required=True,
        help="Implementation version to benchmark (e.g., v0, v1).",
    )
    parser.add_argument(
        "--size",
        type=DatasetSize,
        choices=list(DatasetSize),
        required=True,
        help="Dataset size to use (Small, Medium, Large).",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Directory containing the dataset files (default: data).",
    )
    parser.add_argument(
        "--log-level",
        default="ERROR",
        choices=["ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN"],
        help="Spark log level (default: ERROR).",
    )
    args = parser.parse_args()
    run_benchmarks(
        version=args.version,
        dataset_size=args.size,
        data_dir=args.data_dir,
        log_level=args.log_level,
    )


if __name__ == "__main__":
    main()
