"""Shared pytest fixtures for ShelfPulse offline tests."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from shelfpulse.config import DefectRates, GeneratorConfig, PipelineConfig, StorageConfig, find_project_root
from shelfpulse.generator import generate_dataset
from shelfpulse.pipeline import ShelfPulsePipeline


@pytest.fixture
def project_root() -> Path:
    return find_project_root()


@pytest.fixture
def temp_pipeline_config(tmp_path: Path, project_root: Path) -> PipelineConfig:
    raw_dir = tmp_path / "raw"
    warehouse_path = tmp_path / "warehouse" / "test_shelfpulse.duckdb"
    export_dir = tmp_path / "warehouse" / "exports"
    return PipelineConfig(
        project_root=project_root,
        raw_dir=raw_dir,
        warehouse_path=warehouse_path,
        dq_rules_path=project_root / "config" / "dq_rules.yaml",
        gold_sql_dir=project_root / "sql" / "gold",
        max_retries=3,
        retry_base_delay_sec=0.0,
        storage=StorageConfig(backend="local", local_export_dir=export_dir),
    )


@pytest.fixture
def small_dataset_dir(temp_pipeline_config: PipelineConfig) -> Path:
    """Generate a compact 10-day deterministic dataset for fast integration tests."""
    assert temp_pipeline_config.raw_dir is not None
    cfg = GeneratorConfig(
        days=10,
        seed=123,
        reference_date=date(2026, 6, 15),
        supermarket_rows_per_day=15,
        convenience_rows_per_day=12,
        ecommerce_rows_per_day=10,
        defects=DefectRates(missing_daily_files=1, late_arriving_files=1),
    )
    generate_dataset(temp_pipeline_config.raw_dir, cfg)
    return temp_pipeline_config.raw_dir


@pytest.fixture
def pipeline(temp_pipeline_config: PipelineConfig) -> ShelfPulsePipeline:
    return ShelfPulsePipeline(temp_pipeline_config)
