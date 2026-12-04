# Justfile for big-data-processing

default:
    @just --list

lint:
    uv run ruff check .

format:
    uv run ruff format .

precommit:
    uv run pre-commit run --all-files

run version="v0" size="Small" log_level="ERROR" driver_memory="4g":
    PYTHONPATH=. uv run spark-submit --master "local[*]" --driver-memory {{driver_memory}} src/code_runner.py --version {{version}} --size {{size}} --log-level {{log_level}}

benchmark-metrics version="v0" size="Small" log_level="ERROR" driver_memory="4g" output_dir="results":
    PYTHONPATH=. uv run spark-submit --master "local[*]" --driver-memory {{driver_memory}} src/benchmark_metrics.py --version {{version}} --size {{size}} --log-level {{log_level}} --output-dir {{output_dir}}

benchmark-timings version="v0" size="Small" warmup="1" runs="5" log_level="ERROR" driver_memory="4g" output_dir="results":
    PYTHONPATH=. uv run spark-submit --master "local[*]" --driver-memory {{driver_memory}} src/benchmark_timings.py --version {{version}} --size {{size}} --warmup {{warmup}} --runs {{runs}} --log-level {{log_level}} --output-dir {{output_dir}}
