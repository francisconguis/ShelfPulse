"""Pydantic v2 configuration and schema definitions for ShelfPulse."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field


def find_project_root() -> Path:
    """Resolve the repository root directory."""
    env_root = os.getenv("SHELFPULSE_ROOT")
    if env_root:
        return Path(env_root).resolve()
    # src/shelfpulse/config.py -> parents[2] is repo root
    candidate = Path(__file__).resolve().parents[2]
    if (candidate / "config" / "dq_rules.yaml").exists():
        return candidate
    return Path.cwd().resolve()


class DefectRates(BaseModel):
    """Configurable defect injection probabilities for synthetic data generation."""

    null_sku: float = Field(default=0.012, ge=0.0, le=1.0)
    duplicate_row: float = Field(default=0.015, ge=0.0, le=1.0)
    non_positive_qty: float = Field(default=0.010, ge=0.0, le=1.0)
    price_outlier: float = Field(default=0.008, ge=0.0, le=1.0)
    invalid_date: float = Field(default=0.008, ge=0.0, le=1.0)
    mixed_date_format: float = Field(default=0.050, ge=0.0, le=1.0)
    orphan_sku: float = Field(default=0.010, ge=0.0, le=1.0)
    orphan_store: float = Field(default=0.008, ge=0.0, le=1.0)
    dirty_whitespace_case: float = Field(default=0.060, ge=0.0, le=1.0)
    missing_daily_files: int = Field(default=2, ge=0, le=15)
    late_arriving_files: int = Field(default=2, ge=0, le=10)

    @classmethod
    def high_defect_profile(cls) -> "DefectRates":
        """Elevated defect rates used for --inject-bad-data demonstrations."""
        return cls(
            null_sku=0.08,
            duplicate_row=0.08,
            non_positive_qty=0.07,
            price_outlier=0.06,
            invalid_date=0.06,
            mixed_date_format=0.12,
            orphan_sku=0.07,
            orphan_store=0.06,
            dirty_whitespace_case=0.15,
            missing_daily_files=0,
            late_arriving_files=0,
        )


class GeneratorConfig(BaseModel):
    """Parameters controlling synthetic FMCG data generation."""

    days: int = Field(default=30, ge=1, le=365)
    seed: int = Field(default=42)
    reference_date: date = Field(default_factory=date.today)
    supermarket_rows_per_day: int = Field(default=65, ge=5)
    convenience_rows_per_day: int = Field(default=50, ge=5)
    ecommerce_rows_per_day: int = Field(default=40, ge=5)
    defects: DefectRates = Field(default_factory=DefectRates)


class StorageConfig(BaseModel):
    """Optional cloud storage publishing settings."""

    backend: Literal["local", "bigquery", "azure"] = Field(
        default_factory=lambda: os.getenv("SHELFPULSE_BACKEND", "local").strip().lower()  # type: ignore[arg-type]
    )
    local_export_dir: Path = Field(default_factory=lambda: find_project_root() / "warehouse" / "exports")
    # BigQuery settings (only used when backend == "bigquery")
    gcp_project_id: str | None = Field(default_factory=lambda: os.getenv("SHELFPULSE_GCP_PROJECT"))
    bq_dataset: str = Field(default_factory=lambda: os.getenv("SHELFPULSE_BQ_DATASET", "shelfpulse_gold"))
    # Azure Blob settings (only used when backend == "azure")
    azure_connection_string: str | None = Field(default_factory=lambda: os.getenv("SHELFPULSE_AZURE_CONN_STR"))
    azure_container: str = Field(default_factory=lambda: os.getenv("SHELFPULSE_AZURE_CONTAINER", "shelfpulse-gold"))


class PipelineConfig(BaseModel):
    """Master configuration for ShelfPulse pipeline execution."""

    project_root: Path = Field(default_factory=find_project_root)
    raw_dir: Path | None = None
    warehouse_path: Path | None = None
    dq_rules_path: Path | None = None
    gold_sql_dir: Path | None = None
    max_retries: int = Field(default=3, ge=1, le=5)
    retry_base_delay_sec: float = Field(default=0.25, ge=0.0)
    storage: StorageConfig = Field(default_factory=StorageConfig)

    def model_post_init(self, __context: object) -> None:
        if self.raw_dir is None:
            env_raw = os.getenv("SHELFPULSE_RAW_DIR")
            self.raw_dir = Path(env_raw) if env_raw else self.project_root / "data" / "raw"
        if self.warehouse_path is None:
            env_wh = os.getenv("SHELFPULSE_WAREHOUSE_PATH")
            self.warehouse_path = (
                Path(env_wh) if env_wh else self.project_root / "warehouse" / "shelfpulse.duckdb"
            )
        if self.dq_rules_path is None:
            self.dq_rules_path = self.project_root / "config" / "dq_rules.yaml"
        if self.gold_sql_dir is None:
            self.gold_sql_dir = self.project_root / "sql" / "gold"


# --- Pydantic v2 Silver Record Schemas ---


class ProductSchema(BaseModel):
    sku: str = Field(pattern=r"^SKU-\d{4}$")
    product_name: str = Field(min_length=1)
    brand: str = Field(min_length=1)
    category: str = Field(min_length=1)
    unit_price: float = Field(gt=0)


class StoreSchema(BaseModel):
    store_id: str = Field(pattern=r"^STR-\d{3}$")
    store_name: str = Field(min_length=1)
    channel: Literal["Supermarket", "Convenience", "E-Commerce"]
    region: Literal["Luzon", "Visayas", "Mindanao"]
    city: str = Field(min_length=1)


class SalesRecordSchema(BaseModel):
    transaction_id: str = Field(min_length=1)
    sale_date: date
    store_id: str = Field(pattern=r"^STR-\d{3}$")
    sku: str = Field(pattern=r"^SKU-\d{4}$")
    channel: Literal["Supermarket", "Convenience", "E-Commerce"]
    quantity: int = Field(ge=1, le=500)
    unit_price: float = Field(ge=5.0, le=5000.0)
    gross_amount: float = Field(gt=0)
