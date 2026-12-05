"""Tests for synthetic generator determinism, Pydantic schemas, and CLI entrypoint."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pydantic import ValidationError

from shelfpulse.config import GeneratorConfig, ProductSchema, SalesRecordSchema, StoreSchema
from shelfpulse.generator import PRODUCT_CATALOG, STORE_CATALOG, generate_dataset
from shelfpulse.ingest import compute_sha256


def test_generator_deterministic_with_fixed_seed(tmp_path: Path):
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"
    cfg = GeneratorConfig(days=5, seed=99, reference_date=date(2026, 6, 15))

    generate_dataset(dir_a, cfg)
    generate_dataset(dir_b, cfg)

    files_a = sorted(p.name for p in dir_a.iterdir())
    files_b = sorted(p.name for p in dir_b.iterdir())
    assert files_a == files_b

    for name in files_a:
        assert compute_sha256(dir_a / name) == compute_sha256(dir_b / name)


def test_product_catalog_matches_pydantic_schema():
    assert len(PRODUCT_CATALOG) >= 30
    categories = set()
    for sku, name, brand, category, price in PRODUCT_CATALOG:
        model = ProductSchema(sku=sku, product_name=name, brand=brand, category=category, unit_price=price)
        categories.add(model.category)
    assert categories == {"Hair Care", "Fabric Care", "Oral Care", "Baby Care", "Feminine Care", "Grooming"}


def test_store_catalog_covers_all_ph_regions_and_channels():
    regions = set()
    channels = set()
    for store_id, name, channel, region, city in STORE_CATALOG:
        model = StoreSchema(store_id=store_id, store_name=name, channel=channel, region=region, city=city)
        regions.add(model.region)
        channels.add(model.channel)
    assert regions == {"Luzon", "Visayas", "Mindanao"}
    assert channels == {"Supermarket", "Convenience", "E-Commerce"}


def test_sales_record_schema_validation():
    valid = SalesRecordSchema(
        transaction_id="SUP-20260615-0001",
        sale_date=date(2026, 6, 15),
        store_id="STR-001",
        sku="SKU-0001",
        channel="Supermarket",
        quantity=3,
        unit_price=185.0,
        gross_amount=555.0,
    )
    assert valid.quantity == 3

    with pytest.raises(ValidationError):
        SalesRecordSchema(
            transaction_id="SUP-BAD",
            sale_date=date(2026, 6, 15),
            store_id="INVALID",
            sku="SKU-0001",
            channel="Supermarket",
            quantity=0,
            unit_price=185.0,
            gross_amount=0.0,
        )


def test_cli_run_and_generate_commands(tmp_path: Path, monkeypatch):
    from shelfpulse.__main__ import main

    monkeypatch.setenv("SHELFPULSE_RAW_DIR", str(tmp_path / "raw"))
    monkeypatch.setenv("SHELFPULSE_WAREHOUSE_PATH", str(tmp_path / "wh" / "cli.duckdb"))

    assert main(["generate", "--days", "5", "--seed", "7"]) == 0
    assert main(["run"]) == 0
    assert (tmp_path / "wh" / "cli.duckdb").exists()
