from enum import StrEnum


class Version(StrEnum):
    """Incremental implementation versions evaluated in the benchmark."""

    V0 = "v0"
    V1 = "v1"
    V2 = "v2"
    V3 = "v3"
    V4 = "v4"
    V5 = "v5"

    @property
    def number(self) -> int:
        """Return the numeric version index (e.g., 0 for V0)."""
        return int(self.value.removeprefix("v"))

    @property
    def package_name(self) -> str:
        """Return the subpackage name for this version (e.g., 'version0')."""
        return f"version{self.number}"
