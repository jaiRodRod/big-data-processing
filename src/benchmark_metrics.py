import argparse
import json
import time
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from src.base_query import BaseQuery
from src.code_runner import create_spark_session, discover_queries
from src.enums import DatasetSize, Version


@dataclass
class StageSummary:
    """Aggregated Spark stage metrics across a set of stages."""

    num_stages: int = 0
    num_tasks: int = 0
    input_bytes: int = 0
    input_records: int = 0
    output_bytes: int = 0
    output_records: int = 0
    shuffle_read_bytes: int = 0
    shuffle_read_records: int = 0
    shuffle_write_bytes: int = 0
    shuffle_write_records: int = 0
    shuffle_write_time_ns: int = 0
    shuffle_fetch_wait_time_ms: int = 0
    memory_bytes_spilled: int = 0
    disk_bytes_spilled: int = 0
    peak_execution_memory_bytes: int = 0
    executor_run_time_ms: int = 0
    executor_cpu_time_ns: int = 0
    jvm_gc_time_ms: int = 0


@dataclass
class QueryMetricsResult:
    """Spark execution, I/O, shuffle, and plan metrics for a single query."""

    query_name: str
    version: str
    dataset_size: str
    status: str = "ok"
    error: str | None = None
    load_time_s: float = 0.0
    query_time_s: float = 0.0
    total_time_s: float = 0.0
    num_partitions: int | None = None
    load_stages: StageSummary = field(default_factory=StageSummary)
    exec_stages: StageSummary = field(default_factory=StageSummary)
    total_stages: StageSummary = field(default_factory=StageSummary)
    plan_path: str | None = None


def _fetch_spark_json(ui_url: str, app_id: str, endpoint: str) -> list[dict[str, Any]]:
    """Fetch JSON data from the local Spark UI REST API."""
    url = f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}/{endpoint.lstrip('/')}"
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _aggregate_stages(stages: list[dict[str, Any]]) -> StageSummary:
    """Aggregate numeric Spark metrics across a list of stage dicts."""
    summary = StageSummary(num_stages=len(stages))
    for st in stages:
        summary.num_tasks += int(st.get("numTasks", 0))
        summary.input_bytes += int(st.get("inputBytes", 0))
        summary.input_records += int(st.get("inputRecords", 0))
        summary.output_bytes += int(st.get("outputBytes", 0))
        summary.output_records += int(st.get("outputRecords", 0))
        summary.shuffle_read_bytes += int(st.get("shuffleReadBytes", 0))
        summary.shuffle_read_records += int(st.get("shuffleReadRecords", 0))
        summary.shuffle_write_bytes += int(st.get("shuffleWriteBytes", 0))
        summary.shuffle_write_records += int(st.get("shuffleWriteRecords", 0))
        summary.shuffle_write_time_ns += int(st.get("shuffleWriteTime", 0))
        summary.shuffle_fetch_wait_time_ms += int(st.get("shuffleFetchWaitTime", 0))
        summary.memory_bytes_spilled += int(st.get("memoryBytesSpilled", 0))
        summary.disk_bytes_spilled += int(st.get("diskBytesSpilled", 0))
        summary.peak_execution_memory_bytes = max(
            summary.peak_execution_memory_bytes,
            int(st.get("peakExecutionMemory", 0)),
        )
        summary.executor_run_time_ms += int(st.get("executorRunTime", 0))
        summary.executor_cpu_time_ns += int(st.get("executorCpuTime", 0))
        summary.jvm_gc_time_ms += int(st.get("jvmGcTime", 0))
    return summary


def _collect_new_stages(
    ui_url: str | None,
    app_id: str,
    seen_stage_ids: set[int],
) -> list[dict[str, Any]]:
    """Return stages not yet in seen_stage_ids and mark them as seen."""
    if not ui_url:
        return []
    all_stages = _fetch_spark_json(ui_url, app_id, "stages")
    new_stages = [s for s in all_stages if int(s["stageId"]) not in seen_stage_ids]
    for s in new_stages:
        seen_stage_ids.add(int(s["stageId"]))
    return new_stages


def _benchmark_query_metrics(
    query_cls: type[BaseQuery],
    spark: SparkSession,
    version: Version,
    dataset_size: DatasetSize,
    data_dir: Path,
    plans_dir: Path,
    seen_stage_ids: set[int],
) -> QueryMetricsResult:
    """Run one query and capture Spark stage, shuffle, spill, and plan metrics."""
    query = query_cls(
        spark=spark,
        version=version,
        dataset_size=dataset_size,
        data_dir=data_dir,
    )
    ui_url = spark.sparkContext.uiWebUrl
    app_id = spark.sparkContext.applicationId

    # Ensure any prior stages are marked seen before starting this query.
    _collect_new_stages(ui_url, app_id, seen_stage_ids)

    t_start = time.perf_counter()
    try:
        t_load_start = time.perf_counter()
        data = query.load_data()
        t_load_end = time.perf_counter()
        load_stages = _collect_new_stages(ui_url, app_id, seen_stage_ids)

        t_query_start = time.perf_counter()
        result_df = query.build_query(data)
        num_partitions = result_df.rdd.getNumPartitions()
        executed_plan = result_df._jdf.queryExecution().executedPlan().toString()
        query.execute(result_df)
        t_query_end = time.perf_counter()
        exec_stages = _collect_new_stages(ui_url, app_id, seen_stage_ids)

        plans_dir.mkdir(parents=True, exist_ok=True)
        plan_file = plans_dir / f"{version.value}_{dataset_size.value}_{query.query_name}.txt"
        plan_file.write_text(executed_plan, encoding="utf-8")

        return QueryMetricsResult(
            query_name=query.query_name,
            version=version.value,
            dataset_size=dataset_size.value,
            status="ok",
            load_time_s=t_load_end - t_load_start,
            query_time_s=t_query_end - t_query_start,
            total_time_s=t_query_end - t_start,
            num_partitions=num_partitions,
            load_stages=_aggregate_stages(load_stages),
            exec_stages=_aggregate_stages(exec_stages),
            total_stages=_aggregate_stages(load_stages + exec_stages),
            plan_path=str(plan_file),
        )
    except NotImplementedError as exc:
        return QueryMetricsResult(
            query_name=query.query_name,
            version=version.value,
            dataset_size=dataset_size.value,
            status="not_implemented",
            error=str(exc) or "Not implemented",
        )
    except Exception as exc:
        return QueryMetricsResult(
            query_name=query.query_name,
            version=version.value,
            dataset_size=dataset_size.value,
            status="error",
            error=str(exc),
            total_time_s=time.perf_counter() - t_start,
        )


def _mb(num_bytes: int) -> float:
    return num_bytes / (1024 * 1024)


def _print_summary(results: list[QueryMetricsResult]) -> None:
    """Print a formatted table of Spark execution metrics."""
    print("\n=== Spark Metrics Summary ===")
    header = (
        f"{'Query':<6} {'Stages':>6} {'Tasks':>6} {'Parts':>5} "
        f"{'Read(MB)':>9} {'ShufR(MB)':>10} {'ShufW(MB)':>10} "
        f"{'Spill(MB)':>10} {'GC(ms)':>7} {'Total(s)':>9}  {'Status'}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        t = r.total_stages
        spill_mb = _mb(t.memory_bytes_spilled + t.disk_bytes_spilled)
        parts = str(r.num_partitions) if r.num_partitions is not None else "-"
        status_text = r.status if r.error is None else f"{r.status}: {r.error}"
        print(
            f"{r.query_name:<6} {t.num_stages:>6} {t.num_tasks:>6} {parts:>5} "
            f"{_mb(t.input_bytes):>9.2f} {_mb(t.shuffle_read_bytes):>10.2f} "
            f"{_mb(t.shuffle_write_bytes):>10.2f} {spill_mb:>10.2f} "
            f"{t.jvm_gc_time_ms:>7} {r.total_time_s:>9.3f}  {status_text}"
        )


def run_metrics_benchmark(
    version: Version,
    dataset_size: DatasetSize,
    data_dir: Path = Path("data"),
    output_dir: Path = Path("results"),
    log_level: str = "ERROR",
) -> list[QueryMetricsResult]:
    """Run all queries for a version/size once and collect Spark execution metrics."""
    query_classes = discover_queries(version)
    spark = create_spark_session(
        f"IBM-AML-Metrics-{version.value}-{dataset_size.value}",
        log_level=log_level,
    )
    seen_stage_ids: set[int] = set()
    plans_dir = output_dir / "plans"
    results: list[QueryMetricsResult] = []

    try:
        for query_cls in query_classes:
            result = _benchmark_query_metrics(
                query_cls=query_cls,
                spark=spark,
                version=version,
                dataset_size=dataset_size,
                data_dir=data_dir,
                plans_dir=plans_dir,
                seen_stage_ids=seen_stage_ids,
            )
            results.append(result)
    finally:
        spark.stop()

    output_dir.mkdir(parents=True, exist_ok=True)
    out_file = output_dir / f"metrics_{version.value}_{dataset_size.value}.json"
    out_file.write_text(
        json.dumps([asdict(r) for r in results], indent=2),
        encoding="utf-8",
    )

    _print_summary(results)
    print(f"\nSaved metrics JSON to {out_file}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Collect Spark stage, I/O, shuffle, spill, and plan metrics."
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
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Directory containing the dataset files (default: data).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("results"),
        help="Directory to write metrics JSON and physical plans (default: results).",
    )
    parser.add_argument(
        "--log-level",
        default="ERROR",
        choices=["ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN"],
        help="Spark log level (default: ERROR).",
    )
    args = parser.parse_args()
    run_metrics_benchmark(
        version=args.version,
        dataset_size=args.size,
        data_dir=args.data_dir,
        output_dir=args.output_dir,
        log_level=args.log_level,
    )


if __name__ == "__main__":
    main()
