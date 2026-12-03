from enum import StrEnum
from pathlib import Path


class DatasetSize(StrEnum):
    """Available IBM AML dataset sizes."""

    SMALL = "Small"
    MEDIUM = "Medium"
    LARGE = "Large"

    def transactions_path(self, data_dir: Path = Path("data")) -> Path:
        """Return the CSV path for transactions of this dataset size."""
        return data_dir / f"HI-{self.value}_Trans.csv"

    def accounts_path(self, data_dir: Path = Path("data")) -> Path:
        """Return the CSV path for accounts of this dataset size."""
        return data_dir / f"HI-{self.value}_accounts.csv"
