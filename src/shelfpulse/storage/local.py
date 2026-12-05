"""Local filesystem storage adapter (default, fully offline)."""

from __future__ import annotations

from pathlib import Path

import duckdb

from shelfpulse.storage.base import StorageBackend


class LocalStorage(StorageBackend):
    """Exports Gold tables to local Parquet files alongside the DuckDB warehouse."""

    name = "local"

    def __init__(self, export_dir: Path) -> None:
        self.export_dir = export_dir

    def publish_gold_tables(
        self,
        conn: duckdb.DuckDBPyConnection,
        tables: list[str],
    ) -> dict[str, str]:
        self.export_dir.mkdir(parents=True, exist_ok=True)
        published: dict[str, str] = {}
        for tbl in tables:
            short_name = tbl.split(".")[-1]
            out_path = self.export_dir / f"{short_name}.parquet"
            escaped = str(out_path).replace("'", "''")
            conn.execute(f"COPY {tbl} TO '{escaped}' (FORMAT PARQUET);")
            published[tbl] = str(out_path)
        return published
