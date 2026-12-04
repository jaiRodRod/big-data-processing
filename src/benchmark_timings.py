import argparse
import json
import statistics
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from pyspark.sql import SparkSession

from src.base_query import BaseQuery
from src.code_runner import create_spark_session, discover_queries
from src.enums import DatasetSize, Version


@dataclass
class RunTiming:
    """Timings for a single execution pass."""

    load_time_s: float
    query_time_s: float
    total_time_s: float


@dataclass
class PhaseStats:
    """Distribution statistics for a list of timing samples."""

    median_s: float = 0.0
    min_s: float = 0.0
    max_s: float = 0.0
    stdev_s: float = 0.0


@dataclass
class QueryTimingsResult:
    """Warmup and repeated timing statistics for a single query."""

    query_name: str
    version: str
    dataset_size: str
    warmup_count: int
    runs_count: int
    status: str = "ok"
    error: str | None = None
    warmup_runs: list[RunTiming] = field(default_factory=list)
    measured_runs: list[RunTiming] = field(default_factory=list)
    load_stats: PhaseStats = field(default_factory=PhaseStats)
    query_stats: PhaseStats = field(default_factory=PhaseStats)
    total_stats: PhaseStats = field(default_factory=PhaseStats)


def _compute_stats(samples: list[float]) -> PhaseStats:
    if not samples:
        return PhaseStats()
    return PhaseStats(
        median_s=statistics.median(samples),
        min_s=min(samples),
        max_s=max(samples),
        stdev_s=statistics.stdev(samples) if len(samples) >= 2 else 0.0,
    )


def _execute_once(query: BaseQuery) -> RunTiming:
    """Execute load_data + build_query + execute once and return phase timings."""
    t_start = time.perf_counter()
    t_load_start = time.perf_counter()
    data = query.load_data()
    t_load_end = time.perf_counter()

    t_query_start = time.perf_counter()
    result_df = query.build_query(data)
    query.execute(result_df)
    t_query_end = time.perf_counter()

    return RunTiming(
        load_time_s=t_load_end - t_load_start,
        query_time_s=t_query_end - t_query_start,
        total_time_s=t_query_end - t_start,
    )


def _benchmark_query_timings(
    query_cls: type[BaseQuery],
    spark: SparkSession,
    version: Version,
    dataset_size: DatasetSize,
    data_dir: Path,
    warmup: int,
    runs: int,
) -> QueryTimingsResult:
    """Run warmup and measured iterations for a single query."""
    query = query_cls(
        spark=spark,
        version=version,
        dataset_size=dataset_size,
        data_dir=data_dir,
    )
    warmup_runs: list[RunTiming] = []
    measured_runs: list[RunTiming] = []

    try:
        for _ in range(warmup):
            spark.catalog.clearCache()
            warmup_runs.append(_execute_once(query))

        for _ in range(runs):
            spark.catalog.clearCache()
            measured_runs.append(_execute_once(query))

        return QueryTimingsResult(
            query_name=query.query_name,
            version=version.value,
            dataset_size=dataset_size.value,
            warmup_count=warmup,
            runs_count=runs,
            status="ok",
            warmup_runs=warmup_runs,
            measured_runs=measured_runs,
            load_stats=_compute_stats([r.load_time_s for r in measured_runs]),
            query_stats=_compute_stats([r.query_time_s for r in measured_runs]),
            total_stats=_compute_stats([r.total_time_s for r in measured_runs]),
        )
    except NotImplementedError as exc:
        return QueryTimingsResult(
            query_name=query.query_name,
            version=version.value,
            dataset_size=dataset_size.value,
            warmup_count=warmup,
            runs_count=runs,
            status="not_implemented",
            error=str(exc) or "Not implemented",
        )
    except Exception as exc:
        return QueryTimingsResult(
            query_name=query.query_name,
            version=version.value,
            dataset_size=dataset_size.value,
            warmup_count=warmup,
            runs_count=runs,
            status="error",
            error=str(exc),
        )


def _print_summary(results: list[QueryTimingsResult], warmup: int, runs: int) -> None:
    """Print a formatted table of timing distributions."""
    print(f"\n=== Timings Summary (warmup={warmup}, runs={runs}) ===")
    header = (
        f"{'Query':<6} {'Warmup(s)':>9} {'LoadMed(s)':>10} {'QueryMed(s)':>11} "
        f"{'TotMed(s)':>10} {'TotMin(s)':>10} {'TotMax(s)':>10} {'StdDev(s)':>10}  {'Status'}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        warmup_str = f"{r.warmup_runs[0].total_time_s:.4f}" if r.warmup_runs else "-"
        status_text = r.status if r.error is None else f"{r.status}: {r.error}"
        print(
            f"{r.query_name:<6} {warmup_str:>9} "
            f"{r.load_stats.median_s:>10.4f} {r.query_stats.median_s:>11.4f} "
            f"{r.total_stats.median_s:>10.4f} {r.total_stats.min_s:>10.4f} "
            f"{r.total_stats.max_s:>10.4f} {r.total_stats.stdev_s:>10.4f}  {status_text}"
        )


def run_timings_benchmark(
    version: Version,
    dataset_size: DatasetSize,
    warmup: int = 1,
    runs: int = 5,
    data_dir: Path = Path("data"),
    output_dir: Path = Path("results"),
    log_level: str = "ERROR",
) -> list[QueryTimingsResult]:
    """Run repeated timing benchmarks for all queries of a version and dataset size."""
    if warmup < 0:
        raise ValueError("warmup must be >= 0")
    if runs < 1:
        raise ValueError("runs must be >= 1")

    query_classes = discover_queries(version)
    results: list[QueryTimingsResult] = []

    for query_cls in query_classes:
        spark = create_spark_session(
            f"IBM-AML-Timings-{version.value}-{dataset_size.value}-{query_cls.query_name}",
            log_level=log_level,
        )
        try:
            result = _benchmark_query_timings(
                query_cls=query_cls,
                spark=spark,
                version=version,
                dataset_size=dataset_size,
                data_dir=data_dir,
                warmup=warmup,
                runs=runs,
            )
            results.append(result)
        finally:
            spark.stop()

    output_dir.mkdir(parents=True, exist_ok=True)
    out_file = output_dir / f"timings_{version.value}_{dataset_size.value}.json"
    out_file.write_text(
        json.dumps([asdict(r) for r in results], indent=2),
        encoding="utf-8",
    )

    _print_summary(results, warmup=warmup, runs=runs)
    print(f"\nSaved timings JSON to {out_file}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run warmup + repeated timing benchmarks for Spark queries."
    )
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
        "--warmup",
        type=int,
        default=1,
        help="Number of warmup runs per query before measuring (default: 1).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=5,
        help="Number of measured runs per query (default: 5).",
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
        help="Directory to write timings JSON (default: results).",
    )
    parser.add_argument(
        "--log-level",
        default="ERROR",
        choices=["ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN"],
        help="Spark log level (default: ERROR).",
    )
    args = parser.parse_args()
    run_timings_benchmark(
        version=args.version,
        dataset_size=args.size,
        warmup=args.warmup,
        runs=args.runs,
        data_dir=args.data_dir,
        output_dir=args.output_dir,
        log_level=args.log_level,
    )


if __name__ == "__main__":
    main()
