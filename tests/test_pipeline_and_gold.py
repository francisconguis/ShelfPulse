"""End-to-end pipeline integration tests: idempotency, gold marts, late/missing files, retries, storage."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

import duckdb
import pytest

from shelfpulse.config import StorageConfig
from shelfpulse.pipeline import GOLD_TABLES, ShelfPulsePipeline
from shelfpulse.storage.factory import get_storage_backend


def test_pipeline_idempotency_second_run_zero_duplicates(pipeline: ShelfPulsePipeline, small_dataset_dir: Path):
    ref_dt = date(2026, 6, 15)
    run1 = pipeline.run(reference_date=ref_dt, auto_generate_if_empty=False)
    assert run1.status == "SUCCESS"
    assert run1.files_ingested > 0
    assert run1.rows_in > 0
    assert run1.rows_out > 0

    conn = duckdb.connect(str(pipeline.warehouse_path), read_only=True)
    counts_run1 = {
        "bronze_sup": conn.execute("SELECT COUNT(*) FROM bronze.pos_supermarket_raw;").fetchone()[0],
        "bronze_cnv": conn.execute("SELECT COUNT(*) FROM bronze.pos_convenience_raw;").fetchone()[0],
        "bronze_eco": conn.execute("SELECT COUNT(*) FROM bronze.ecommerce_orders_raw;").fetchone()[0],
        "silver_sales": conn.execute("SELECT COUNT(*) FROM silver.sales;").fetchone()[0],
        "silver_quar": conn.execute("SELECT COUNT(*) FROM silver.quarantine;").fetchone()[0],
        "gold_fact": conn.execute("SELECT COUNT(*) FROM gold.fact_sales;").fetchone()[0],
    }
    conn.close()

    # Second run with identical raw files must ingest 0 files and 0 rows
    run2 = pipeline.run(reference_date=ref_dt, auto_generate_if_empty=False)
    assert run2.status == "SUCCESS"
    assert run2.files_ingested == 0
    assert run2.files_skipped == run1.files_discovered
    assert run2.rows_in == 0
    assert run2.rows_out == 0
    assert run2.rows_quarantined == 0

    conn = duckdb.connect(str(pipeline.warehouse_path), read_only=True)
    counts_run2 = {
        "bronze_sup": conn.execute("SELECT COUNT(*) FROM bronze.pos_supermarket_raw;").fetchone()[0],
        "bronze_cnv": conn.execute("SELECT COUNT(*) FROM bronze.pos_convenience_raw;").fetchone()[0],
        "bronze_eco": conn.execute("SELECT COUNT(*) FROM bronze.ecommerce_orders_raw;").fetchone()[0],
        "silver_sales": conn.execute("SELECT COUNT(*) FROM silver.sales;").fetchone()[0],
        "silver_quar": conn.execute("SELECT COUNT(*) FROM silver.quarantine;").fetchone()[0],
        "gold_fact": conn.execute("SELECT COUNT(*) FROM gold.fact_sales;").fetchone()[0],
    }
    conn.close()
    assert counts_run2 == counts_run1


def test_gold_star_schema_and_marts_correctness(pipeline: ShelfPulsePipeline, small_dataset_dir: Path):
    pipeline.run(reference_date=date(2026, 6, 15), auto_generate_if_empty=False)
    conn = duckdb.connect(str(pipeline.warehouse_path), read_only=True)

    # Every clean silver.sales row maps 1:1 to gold.fact_sales
    silver_cnt = conn.execute("SELECT COUNT(*) FROM silver.sales;").fetchone()[0]
    fact_cnt = conn.execute("SELECT COUNT(*) FROM gold.fact_sales;").fetchone()[0]
    assert fact_cnt == silver_cnt and fact_cnt > 0

    fact_rev = conn.execute("SELECT ROUND(SUM(gross_amount), 2) FROM gold.fact_sales;").fetchone()[0]
    cat_rev = conn.execute("SELECT ROUND(SUM(total_revenue_php), 2) FROM gold.daily_sales_by_category;").fetchone()[0]
    reg_rev = conn.execute("SELECT ROUND(SUM(total_revenue_php), 2) FROM gold.sales_by_region_channel;").fetchone()[0]
    sku_rev = conn.execute("SELECT ROUND(SUM(total_revenue_php), 2) FROM gold.top_skus;").fetchone()[0]

    assert cat_rev == pytest.approx(fact_rev, abs=0.05)
    assert reg_rev == pytest.approx(fact_rev, abs=0.05)
    assert sku_rev == pytest.approx(fact_rev, abs=0.05)

    # top_skus must be ordered descending by total_revenue_php
    revs = [r[0] for r in conn.execute("SELECT total_revenue_php FROM gold.top_skus;").fetchall()]
    assert revs == sorted(revs, reverse=True)

    # Dimensions populated
    assert conn.execute("SELECT COUNT(*) FROM gold.dim_product;").fetchone()[0] == 36
    assert conn.execute("SELECT COUNT(*) FROM gold.dim_store;").fetchone()[0] == 28
    assert conn.execute("SELECT COUNT(*) FROM gold.dim_date;").fetchone()[0] >= 1
    conn.close()


def test_late_arriving_and_missing_daily_file_handling(pipeline: ShelfPulsePipeline, small_dataset_dir: Path):
    # Verify generator actually omitted a convenience day and produced a late file
    conv_files = list(small_dataset_dir.glob("pos_convenience_*.csv"))
    late_files = list(small_dataset_dir.glob("*_late.csv"))
    assert len(conv_files) == 9  # 10 days minus 1 missing day
    assert len(late_files) == 1

    run1 = pipeline.run(reference_date=date(2026, 6, 15), auto_generate_if_empty=False)
    assert run1.status == "SUCCESS"

    conn = duckdb.connect(str(pipeline.warehouse_path), read_only=True)
    before_fact = conn.execute("SELECT COUNT(*) FROM gold.fact_sales;").fetchone()[0]
    conn.close()

    # Now drop a brand-new late-arriving backfill file for an earlier date
    late_path = small_dataset_dir / "pos_supermarket_2026-06-15_backfill.csv"
    with late_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["txn_id", "sale_date", "store_code", "item_sku", "qty_sold", "unit_price_php", "total_amt_php", "payment_type"])
        w.writerow(["SUP-LATE-001", "06/10/2026", "STR-001", "SKU-0001", "4", "185.00", "740.00", "GCash"])
        w.writerow(["SUP-LATE-002", "06/10/2026", "STR-002", "SKU-0007", "3", "145.00", "435.00", "Cash"])

    run2 = pipeline.run(reference_date=date(2026, 6, 15), auto_generate_if_empty=False)
    assert run2.files_ingested == 1
    assert run2.rows_out == 2

    conn = duckdb.connect(str(pipeline.warehouse_path), read_only=True)
    after_fact = conn.execute("SELECT COUNT(*) FROM gold.fact_sales;").fetchone()[0]
    conn.close()
    assert after_fact == before_fact + 2


def test_inject_bad_data_produces_quarantine_and_dq_failures(pipeline: ShelfPulsePipeline, small_dataset_dir: Path):
    ref_dt = date(2026, 6, 15)
    pipeline.run(reference_date=ref_dt, auto_generate_if_empty=False)

    bad_run = pipeline.run(inject_bad_data=True, reference_date=ref_dt, auto_generate_if_empty=False)
    assert bad_run.status == "SUCCESS"
    assert bad_run.files_ingested == 3
    assert bad_run.rows_quarantined > 0
    assert bad_run.dq_rules_failed > 0
    assert bad_run.dq_score < 100.0


def test_pipeline_step_retry_with_exponential_backoff(pipeline: ShelfPulsePipeline):
    conn = duckdb.connect(":memory:")
    from shelfpulse.ingest import init_warehouse

    init_warehouse(conn)
    steps_log = []
    attempts = {"count": 0}

    def flaky_step():
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("Transient warehouse lock")
        return "ok", {"rows_out": 5, "message": "Recovered on 3rd attempt"}

    result = pipeline._execute_step(conn, "run_retry", "flaky_step", flaky_step, steps_log)
    assert result == "ok"
    assert len(steps_log) == 3
    assert [s.status for s in steps_log] == ["FAILED", "FAILED", "SUCCESS"]

    recorded = conn.execute(
        "SELECT attempt, status FROM meta.pipeline_steps WHERE run_id='run_retry' ORDER BY attempt;"
    ).fetchall()
    assert recorded == [(1, "FAILED"), (2, "FAILED"), (3, "SUCCESS")]
    conn.close()


def test_pipeline_step_exhausts_retries_and_raises(pipeline: ShelfPulsePipeline):
    conn = duckdb.connect(":memory:")
    from shelfpulse.ingest import init_warehouse

    init_warehouse(conn)
    steps_log = []

    def always_fails():
        raise ValueError("Permanent schema corruption")

    with pytest.raises(ValueError, match="Permanent schema corruption"):
        pipeline._execute_step(conn, "run_fail", "broken_step", always_fails, steps_log)

    assert len(steps_log) == 3
    assert all(s.status == "FAILED" for s in steps_log)
    conn.close()


def test_local_storage_exports_all_gold_parquet_files(pipeline: ShelfPulsePipeline, small_dataset_dir: Path):
    pipeline.run(reference_date=date(2026, 6, 15), auto_generate_if_empty=False)
    export_dir = pipeline.config.storage.local_export_dir
    for tbl in GOLD_TABLES:
        parquet_file = export_dir / f"{tbl.split('.')[-1]}.parquet"
        assert parquet_file.exists() and parquet_file.stat().st_size > 0


def test_cloud_storage_factory_validates_missing_credentials():
    with pytest.raises(ValueError, match="SHELFPULSE_GCP_PROJECT"):
        get_storage_backend(StorageConfig(backend="bigquery", gcp_project_id=None))

    with pytest.raises(ValueError, match="SHELFPULSE_AZURE_CONN_STR"):
        get_storage_backend(StorageConfig(backend="azure", azure_connection_string=None))


def test_pipeline_reset_rebuilds_clean_warehouse(pipeline: ShelfPulsePipeline, small_dataset_dir: Path):
    ref_dt = date(2026, 6, 15)
    run1 = pipeline.run(reference_date=ref_dt, auto_generate_if_empty=False)
    run2 = pipeline.run(reset=True, reference_date=ref_dt, auto_generate_if_empty=False)

    assert run2.files_ingested == run1.files_ingested
    conn = duckdb.connect(str(pipeline.warehouse_path), read_only=True)
    total_runs = conn.execute("SELECT COUNT(*) FROM meta.pipeline_runs;").fetchone()[0]
    conn.close()
    assert total_runs == 1
