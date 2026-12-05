"""Bronze layer ingestion with SHA-256 idempotency and append-only landing."""

from __future__ import annotations

import csv
import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd


@dataclass(frozen=True)
class DiscoveredFile:
    path: Path
    source_type: str
    file_sha256: str


@dataclass
class IngestionStats:
    files_discovered: int = 0
    files_ingested: int = 0
    files_skipped: int = 0
    rows_ingested: int = 0
    rows_by_source: dict[str, int] = field(default_factory=dict)
    ingested_hashes: list[str] = field(default_factory=list)


def compute_sha256(file_path: Path) -> str:
    """Compute SHA-256 hex digest for a file."""
    hasher = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def classify_raw_file(file_path: Path) -> str | None:
    """Classify a raw file into its logical bronze source type."""
    name = file_path.name.lower()
    if name.startswith("products_master") and name.endswith(".csv"):
        return "products_master"
    if name.startswith("stores_master") and name.endswith(".csv"):
        return "stores_master"
    if name.startswith("pos_supermarket_") and name.endswith(".csv"):
        return "pos_supermarket"
    if name.startswith("pos_convenience_") and name.endswith(".csv"):
        return "pos_convenience"
    if name.startswith("ecommerce_orders_") and name.endswith(".json"):
        return "ecommerce_orders"
    return None


def discover_raw_files(raw_dir: Path) -> list[DiscoveredFile]:
    """Scan raw_dir and return classified files with SHA-256 digests."""
    if not raw_dir.exists():
        return []

    discovered: list[DiscoveredFile] = []
    # Sort so master files come first, then daily files chronologically
    for path in sorted(raw_dir.iterdir()):
        if not path.is_file():
            continue
        source_type = classify_raw_file(path)
        if source_type is None:
            continue
        discovered.append(
            DiscoveredFile(
                path=path,
                source_type=source_type,
                file_sha256=compute_sha256(path),
            )
        )
    # Ensure master files are always ordered before transaction files
    priority = {
        "products_master": 0,
        "stores_master": 1,
        "pos_supermarket": 2,
        "pos_convenience": 3,
        "ecommerce_orders": 4,
    }
    discovered.sort(key=lambda d: (priority.get(d.source_type, 99), d.path.name))
    return discovered


def init_warehouse(conn: duckdb.DuckDBPyConnection) -> None:
    """Create medallion schemas and tables if they do not already exist."""
    conn.execute("CREATE SCHEMA IF NOT EXISTS meta;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS bronze;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS silver;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS gold;")

    # Metadata & observability tables
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS meta.ingested_files (
            file_sha256 VARCHAR PRIMARY KEY,
            file_name VARCHAR NOT NULL,
            source_type VARCHAR NOT NULL,
            row_count BIGINT NOT NULL,
            run_id VARCHAR NOT NULL,
            ingested_at TIMESTAMP NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
            run_id VARCHAR PRIMARY KEY,
            started_at TIMESTAMP NOT NULL,
            finished_at TIMESTAMP,
            status VARCHAR NOT NULL,
            rows_in BIGINT DEFAULT 0,
            rows_out BIGINT DEFAULT 0,
            rows_quarantined BIGINT DEFAULT 0,
            dq_score DOUBLE,
            step_details_json VARCHAR,
            error_message VARCHAR
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS meta.pipeline_steps (
            run_id VARCHAR NOT NULL,
            step_name VARCHAR NOT NULL,
            attempt INTEGER NOT NULL,
            status VARCHAR NOT NULL,
            duration_ms DOUBLE NOT NULL,
            rows_in BIGINT DEFAULT 0,
            rows_out BIGINT DEFAULT 0,
            rows_quarantined BIGINT DEFAULT 0,
            message VARCHAR,
            recorded_at TIMESTAMP NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS meta.dq_results (
            run_id VARCHAR NOT NULL,
            rule VARCHAR NOT NULL,
            table_name VARCHAR NOT NULL,
            column_name VARCHAR,
            rule_type VARCHAR NOT NULL,
            severity VARCHAR NOT NULL,
            passed_count BIGINT NOT NULL,
            failed_count BIGINT NOT NULL,
            failure_rate DOUBLE NOT NULL,
            threshold DOUBLE NOT NULL,
            status VARCHAR NOT NULL,
            details VARCHAR,
            evaluated_at TIMESTAMP NOT NULL
        );
        """
    )

    # Bronze tables (append-only, raw strings preserved as-is + lineage metadata)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.pos_supermarket_raw (
            txn_id VARCHAR,
            sale_date VARCHAR,
            store_code VARCHAR,
            item_sku VARCHAR,
            qty_sold VARCHAR,
            unit_price_php VARCHAR,
            total_amt_php VARCHAR,
            payment_type VARCHAR,
            source_file VARCHAR NOT NULL,
            file_sha256 VARCHAR NOT NULL,
            ingested_at TIMESTAMP NOT NULL,
            run_id VARCHAR NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.pos_convenience_raw (
            receipt_no VARCHAR,
            transaction_dt VARCHAR,
            branch_id VARCHAR,
            sku_code VARCHAR,
            units VARCHAR,
            price_per_unit VARCHAR,
            gross_sales VARCHAR,
            cashier_shift VARCHAR,
            source_file VARCHAR NOT NULL,
            file_sha256 VARCHAR NOT NULL,
            ingested_at TIMESTAMP NOT NULL,
            run_id VARCHAR NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.ecommerce_orders_raw (
            raw_json VARCHAR,
            source_file VARCHAR NOT NULL,
            file_sha256 VARCHAR NOT NULL,
            ingested_at TIMESTAMP NOT NULL,
            run_id VARCHAR NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.products_master_raw (
            sku VARCHAR,
            product_name VARCHAR,
            brand VARCHAR,
            category VARCHAR,
            unit_price VARCHAR,
            source_file VARCHAR NOT NULL,
            file_sha256 VARCHAR NOT NULL,
            ingested_at TIMESTAMP NOT NULL,
            run_id VARCHAR NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.stores_master_raw (
            store_id VARCHAR,
            store_name VARCHAR,
            channel VARCHAR,
            region VARCHAR,
            city VARCHAR,
            source_file VARCHAR NOT NULL,
            file_sha256 VARCHAR NOT NULL,
            ingested_at TIMESTAMP NOT NULL,
            run_id VARCHAR NOT NULL
        );
        """
    )

    # Silver tables
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver.products (
            sku VARCHAR PRIMARY KEY,
            product_name VARCHAR NOT NULL,
            brand VARCHAR NOT NULL,
            category VARCHAR NOT NULL,
            unit_price DOUBLE NOT NULL,
            source_file VARCHAR NOT NULL,
            run_id VARCHAR NOT NULL,
            updated_at TIMESTAMP NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver.stores (
            store_id VARCHAR PRIMARY KEY,
            store_name VARCHAR NOT NULL,
            channel VARCHAR NOT NULL,
            region VARCHAR NOT NULL,
            city VARCHAR NOT NULL,
            source_file VARCHAR NOT NULL,
            run_id VARCHAR NOT NULL,
            updated_at TIMESTAMP NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver.sales (
            transaction_id VARCHAR PRIMARY KEY,
            sale_date DATE NOT NULL,
            store_id VARCHAR NOT NULL,
            sku VARCHAR NOT NULL,
            channel VARCHAR NOT NULL,
            quantity INTEGER NOT NULL,
            unit_price DOUBLE NOT NULL,
            gross_amount DOUBLE NOT NULL,
            source_file VARCHAR NOT NULL,
            run_id VARCHAR NOT NULL,
            ingested_at TIMESTAMP NOT NULL
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver.quarantine (
            quarantine_id VARCHAR NOT NULL,
            run_id VARCHAR NOT NULL,
            source_table VARCHAR NOT NULL,
            source_file VARCHAR NOT NULL,
            transaction_id VARCHAR,
            rule_name VARCHAR NOT NULL,
            severity VARCHAR NOT NULL,
            reason VARCHAR NOT NULL,
            raw_payload VARCHAR,
            quarantined_at TIMESTAMP NOT NULL
        );
        """
    )


def _read_csv_as_strings(file_path: Path, expected_cols: list[str]) -> pd.DataFrame:
    rows: list[dict[str, str | None]] = []
    with file_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for rec in reader:
            rows.append({col: rec.get(col) for col in expected_cols})
    return pd.DataFrame(rows, columns=expected_cols)


def _read_jsonl_lines(file_path: Path) -> pd.DataFrame:
    lines: list[str] = []
    with file_path.open("r", encoding="utf-8") as f:
        for line in f:
            stripped = line.strip()
            if stripped:
                lines.append(stripped)
    return pd.DataFrame({"raw_json": lines})


def ingest_to_bronze(
    conn: duckdb.DuckDBPyConnection,
    discovered_files: list[DiscoveredFile],
    run_id: str,
) -> IngestionStats:
    """Append newly discovered files into bronze tables, skipping already-ingested SHA-256 hashes."""
    init_warehouse(conn)
    stats = IngestionStats(files_discovered=len(discovered_files))

    existing_hashes = {
        row[0] for row in conn.execute("SELECT file_sha256 FROM meta.ingested_files;").fetchall()
    }

    now = datetime.now(timezone.utc).replace(tzinfo=None)

    csv_specs: dict[str, tuple[str, list[str]]] = {
        "pos_supermarket": (
            "bronze.pos_supermarket_raw",
            [
                "txn_id",
                "sale_date",
                "store_code",
                "item_sku",
                "qty_sold",
                "unit_price_php",
                "total_amt_php",
                "payment_type",
            ],
        ),
        "pos_convenience": (
            "bronze.pos_convenience_raw",
            [
                "receipt_no",
                "transaction_dt",
                "branch_id",
                "sku_code",
                "units",
                "price_per_unit",
                "gross_sales",
                "cashier_shift",
            ],
        ),
        "products_master": (
            "bronze.products_master_raw",
            ["sku", "product_name", "brand", "category", "unit_price"],
        ),
        "stores_master": (
            "bronze.stores_master_raw",
            ["store_id", "store_name", "channel", "region", "city"],
        ),
    }

    for item in discovered_files:
        if item.file_sha256 in existing_hashes:
            stats.files_skipped += 1
            continue

        if item.source_type == "ecommerce_orders":
            df = _read_jsonl_lines(item.path)
            target_table = "bronze.ecommerce_orders_raw"
        else:
            target_table, expected_cols = csv_specs[item.source_type]
            df = _read_csv_as_strings(item.path, expected_cols)

        df["source_file"] = item.path.name
        df["file_sha256"] = item.file_sha256
        df["ingested_at"] = now
        df["run_id"] = run_id

        row_count = len(df)
        if row_count > 0:
            conn.register("_bronze_batch", df)
            conn.execute(f"INSERT INTO {target_table} SELECT * FROM _bronze_batch;")
            conn.unregister("_bronze_batch")

        conn.execute(
            """
            INSERT INTO meta.ingested_files
                (file_sha256, file_name, source_type, row_count, run_id, ingested_at)
            VALUES (?, ?, ?, ?, ?, ?);
            """,
            [item.file_sha256, item.path.name, item.source_type, row_count, run_id, now],
        )

        existing_hashes.add(item.file_sha256)
        stats.files_ingested += 1
        stats.rows_ingested += row_count
        stats.rows_by_source[item.source_type] = stats.rows_by_source.get(item.source_type, 0) + row_count
        stats.ingested_hashes.append(item.file_sha256)

    return stats
