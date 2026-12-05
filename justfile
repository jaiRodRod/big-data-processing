# Justfile for big-data-processing

default:
    @just --list

# Check and install project dependencies on Fedora (Java, Python, uv, Spark, LaTeX, git)
setup:
    #!/usr/bin/env bash
    set -euo pipefail

    if ! command -v dnf >/dev/null 2>&1; then
        echo "Error: 'dnf' not found. This setup recipe is aimed at Fedora systems."
        exit 1
    fi

    missing_dnf_pkgs=()

    add_pkg() {
        local pkg="$1"
        for existing in "${missing_dnf_pkgs[@]+"${missing_dnf_pkgs[@]}"}"; do
            if [[ "$existing" == "$pkg" ]]; then
                return
            fi
        done
        missing_dnf_pkgs+=("$pkg")
    }

    echo "==> Checking system dependencies (Fedora)..."

    # Git
    if command -v git >/dev/null 2>&1; then
        echo "  [ok] git ($(git --version))"
    else
        echo "  [missing] git"
        add_pkg "git"
    fi

    # Java (OpenJDK 17+ required by PySpark 3.5+/4.x)
    if command -v java >/dev/null 2>&1; then
        java_ver=$(java -version 2>&1 | head -n 1)
        echo "  [ok] java ($java_ver)"
    else
        echo "  [missing] java (OpenJDK 21)"
        add_pkg "java-21-openjdk-devel"
    fi

    # Python >= 3.11
    if command -v python3 >/dev/null 2>&1; then
        py_ok=$(python3 -c 'import sys; print(int(sys.version_info >= (3, 11)))')
        if [[ "$py_ok" -eq 1 ]]; then
            echo "  [ok] $(python3 --version)"
        else
            echo "  [missing] python3 >= 3.11 (found $(python3 --version))"
            add_pkg "python3"
        fi
    else
        echo "  [missing] python3"
        add_pkg "python3"
    fi

    # LaTeX (pdflatex, latexmk, and packages used in latex/informe.tex)
    if command -v pdflatex >/dev/null 2>&1; then
        echo "  [ok] pdflatex"
    else
        echo "  [missing] pdflatex"
        add_pkg "texlive-latex"
    fi

    if command -v latexmk >/dev/null 2>&1; then
        echo "  [ok] latexmk"
    else
        echo "  [missing] latexmk"
        add_pkg "latexmk"
    fi

    declare -A tex_packages=(
        ["spanish.ldf"]="texlive-babel-spanish"
        ["geometry.sty"]="texlive-geometry"
        ["parskip.sty"]="texlive-parskip"
        ["fancyhdr.sty"]="texlive-fancyhdr"
        ["graphicx.sty"]="texlive-graphics"
        ["booktabs.sty"]="texlive-booktabs"
        ["float.sty"]="texlive-float"
        ["listings.sty"]="texlive-listings"
        ["xcolor.sty"]="texlive-xcolor"
        ["amsmath.sty"]="texlive-amsmath"
        ["hyperref.sty"]="texlive-hyperref"
    )

    if command -v kpsewhich >/dev/null 2>&1; then
        for tex_file in "${!tex_packages[@]}"; do
            if ! kpsewhich "$tex_file" >/dev/null 2>&1; then
                echo "  [missing] LaTeX package for $tex_file (${tex_packages[$tex_file]})"
                add_pkg "${tex_packages[$tex_file]}"
            fi
        done
        echo "  [ok] LaTeX style packages checked"
    else
        for pkg in "${tex_packages[@]}"; do
            add_pkg "$pkg"
        done
    fi

    if [[ ${#missing_dnf_pkgs[@]} -gt 0 ]]; then
        echo "==> Installing missing Fedora packages: ${missing_dnf_pkgs[*]}"
        sudo dnf install -y "${missing_dnf_pkgs[@]}"
    else
        echo "==> All system packages already installed."
    fi

    # uv (Python package/venv manager)
    echo "==> Checking uv..."
    if command -v uv >/dev/null 2>&1; then
        echo "  [ok] $(uv --version)"
    else
        echo "  [missing] uv — installing..."
        if ! sudo dnf install -y uv; then
            curl -LsSf https://astral.sh/uv/install.sh | sh
            export PATH="$HOME/.local/bin:$PATH"
        fi
    fi

    # Python venv, PySpark (Spark), Ruff, and pre-commit
    echo "==> Syncing Python & Spark environment with uv..."
    uv sync

    echo "==> Verifying Spark (via PySpark)..."
    if uv run spark-submit --version >/dev/null 2>&1; then
        echo "  [ok] spark-submit available in .venv"
    else
        echo "  [error] spark-submit failed to run. Check Java and PySpark setup."
        exit 1
    fi

    # Pre-commit git hook
    if [[ -d .git && ! -f .git/hooks/pre-commit ]]; then
        echo "==> Installing pre-commit git hook..."
        uv run pre-commit install
    else
        echo "  [ok] pre-commit hook already configured"
    fi

    # Dataset check
    if compgen -G "data/*.csv" >/dev/null; then
        echo "  [ok] Dataset CSV files found in data/"
    else
        echo "  [note] No CSV files found in data/. Place the IBM AML dataset CSVs in data/ before running queries."
    fi

    echo "==> Setup complete!"

lint:
    uv run ruff check .

format:
    uv run ruff format .

precommit:
    uv run pre-commit run --all-files

spark_java_opts := "-XX:CompileCommand=exclude,java/io/FilterOutputStream.close -XX:TieredStopAtLevel=1"

convert-parquet size="Small" log_level="ERROR" driver_memory="4g" output_dir="results":
    PYTHONPATH=. uv run spark-submit --master "local[*]" --driver-memory {{driver_memory}} --conf "spark.driver.extraJavaOptions={{spark_java_opts}}" src/convert_to_parquet.py --size {{size}} --log-level {{log_level}} --output-dir {{output_dir}}

run version="v0" size="Small" log_level="ERROR" driver_memory="4g":
    PYTHONPATH=. uv run spark-submit --master "local[*]" --driver-memory {{driver_memory}} --conf "spark.driver.extraJavaOptions={{spark_java_opts}}" src/code_runner.py --version {{version}} --size {{size}} --log-level {{log_level}}

benchmark-metrics version="v0" size="Small" log_level="ERROR" driver_memory="4g" output_dir="results":
    PYTHONPATH=. uv run spark-submit --master "local[*]" --driver-memory {{driver_memory}} --conf "spark.driver.extraJavaOptions={{spark_java_opts}}" src/benchmark_metrics.py --version {{version}} --size {{size}} --log-level {{log_level}} --output-dir {{output_dir}}

benchmark-timings version="v0" size="Small" warmup="1" runs="5" log_level="ERROR" driver_memory="4g" output_dir="results":
    PYTHONPATH=. uv run spark-submit --master "local[*]" --driver-memory {{driver_memory}} --conf "spark.driver.extraJavaOptions={{spark_java_opts}}" src/benchmark_timings.py --version {{version}} --size {{size}} --warmup {{warmup}} --runs {{runs}} --log-level {{log_level}} --output-dir {{output_dir}}
