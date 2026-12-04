from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from src.enums import DatasetSize, Version


class BaseQuery(ABC):
    """Abstract base class that all qN_vM query implementations must inherit from."""

    query_name: str = "Q"

    def __init__(
        self,
        spark: SparkSession,
        version: Version,
        dataset_size: DatasetSize,
        data_dir: Path = Path("data"),
    ) -> None:
        self.spark = spark
        self.version = version
        self.dataset_size = dataset_size
        self.data_dir = data_dir

    @abstractmethod
    def load_data(self) -> dict[str, DataFrame]:
        """Load the input DataFrames required by the query (e.g., transactions, accounts)."""

    @abstractmethod
    def build_query(self, data: dict[str, DataFrame]) -> DataFrame:
        """Build and return the Spark DataFrame representing the analytical query."""

    @abstractmethod
    def execute(self, result_df: DataFrame) -> Any:
        """Trigger a Spark action on the resulting DataFrame to materialize the query."""
