"""Abstract interface for publishing Gold layer tables to a storage backend."""

from __future__ import annotations

from abc import ABC, abstractmethod

import duckdb


class StorageBackend(ABC):
    """Pluggable destination for Gold layer analytics tables."""

    name: str = "base"

    @abstractmethod
    def publish_gold_tables(
        self,
        conn: duckdb.DuckDBPyConnection,
        tables: list[str],
    ) -> dict[str, str]:
        """Publish the specified Gold tables and return a mapping of table -> destination URI."""
