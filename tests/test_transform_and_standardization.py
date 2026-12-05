"""Tests for multi-channel schema standardization, date parsing, deduplication, and quarantine routing."""

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

import duckdb

from shelfpulse.dq.engine import load_dq_rules
from shelfpulse.generator import write_master_files
from shelfpulse.ingest import discover_raw_files, ingest_to_bronze, init_warehouse
from shelfpulse.transform import parse_flexible_date, transform_bronze_to_silver


def test_parse_flexible_date_formats():
    assert parse_flexible_date("06/15/2026") == date(2026, 6, 15)
    assert parse_flexible_date("2026/06/15") == date(2026, 6, 15)
    assert parse_flexible_date("2026-06-15") == date(2026, 6, 15)
    assert parse_flexible_date("15-Jun-2026") == date(2026, 6, 15)
    assert parse_flexible_date("2026-06-15T14:32:05") == date(2026, 6, 15)
    assert parse_flexible_date("2026-02-30") is None
    assert parse_flexible_date("not-a-date") is None
    assert parse_flexible_date("") is None


def test_schema_standardization_across_all_three_channels(tmp_path: Path, project_root: Path):
    raw_dir = tmp_path / "raw"
    write_master_files(raw_dir)

    # Supermarket CSV with MM/DD/YYYY and dirty whitespace/case
    with (raw_dir / "pos_supermarket_2026-06-15.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["txn_id", "sale_date", "store_code", "item_sku", "qty_sold", "unit_price_php", "total_amt_php", "payment_type"])
        w.writerow([" sup-001 ", "06/15/2026", "  str-001 ", "  sku-0001  ", "3", "185.00", "555.00", "GCash"])

    # Convenience CSV with YYYY/MM/DD and mixed DD-Mon-YYYY
    with (raw_dir / "pos_convenience_2026-06-15.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["receipt_no", "transaction_dt", "branch_id", "sku_code", "units", "price_per_unit", "gross_sales", "cashier_shift"])
        w.writerow(["CNV-001", "2026/06/15", "STR-013", "SKU-0002", "2", "195.00", "390.00", "Morning"])
        w.writerow(["CNV-002", "15-Jun-2026", "str-014 ", "sku-0003", "1", "84.00", "84.00", "Afternoon"])

    # E-Commerce nested JSONL
    eco_rec = {
        "order_id": "ECO-001",
        "order_timestamp": "2026-06-15T10:20:30",
        "fulfillment": {"store_id": " str-023 ", "warehouse_hub": "Luzon-Hub"},
        "customer": {"region": "Luzon", "city": "Paranaque"},
        "line_item": {"sku": " sku-0004 ", "quantity": 2, "unit_price": 265.00, "discount_php": 10.0},
    }
    (raw_dir / "ecommerce_orders_2026-06-15.json").write_text(json.dumps(eco_rec) + "\n", encoding="utf-8")

    conn = duckdb.connect(":memory:")
    init_warehouse(conn)
    discovered = discover_raw_files(raw_dir)
    ing = ingest_to_bronze(conn, discovered, "run_std")
    rules = load_dq_rules(project_root / "config" / "dq_rules.yaml")
    tr = transform_bronze_to_silver(conn, ing.ingested_hashes, rules, "run_std")

    assert tr.rows_quarantined == 0
    sales = conn.execute(
        "SELECT transaction_id, sale_date, store_id, sku, channel, quantity, gross_amount FROM silver.sales ORDER BY transaction_id;"
    ).fetchall()
    assert len(sales) == 4
    channels = {r[4] for r in sales}
    assert channels == {"Supermarket", "Convenience", "E-Commerce"}
    # Verify whitespace/case normalization
    sup_row = [r for r in sales if r[0] == "SUP-001"][0]
    assert sup_row[1] == date(2026, 6, 15)
    assert sup_row[2] == "STR-001"
    assert sup_row[3] == "SKU-0001"
    # Verify e-commerce discount applied cleanly
    eco_row = [r for r in sales if r[0] == "ECO-001"][0]
    assert eco_row[6] == 520.0
    conn.close()


def test_quarantine_routing_for_each_defect_type(tmp_path: Path, project_root: Path):
    raw_dir = tmp_path / "raw"
    write_master_files(raw_dir)

    with (raw_dir / "pos_supermarket_2026-06-15.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["txn_id", "sale_date", "store_code", "item_sku", "qty_sold", "unit_price_php", "total_amt_php", "payment_type"])
        # 1. Valid row
        w.writerow(["SUP-OK", "06/15/2026", "STR-001", "SKU-0001", "2", "185.00", "370.00", "Cash"])
        # 2. Duplicate of SUP-OK
        w.writerow(["SUP-OK", "06/15/2026", "STR-001", "SKU-0001", "2", "185.00", "370.00", "Cash"])
        # 3. Null SKU
        w.writerow(["SUP-NULLSKU", "06/15/2026", "STR-001", "", "1", "185.00", "185.00", "Cash"])
        # 4. Negative qty
        w.writerow(["SUP-NEGQTY", "06/15/2026", "STR-001", "SKU-0001", "-2", "185.00", "-370.00", "Cash"])
        # 5. Price outlier
        w.writerow(["SUP-PRICE", "06/15/2026", "STR-001", "SKU-0001", "1", "99999.00", "99999.00", "Cash"])
        # 6. Invalid date
        w.writerow(["SUP-BADDATE", "2026-02-30", "STR-001", "SKU-0001", "1", "185.00", "185.00", "Cash"])
        # 7. Orphan SKU
        w.writerow(["SUP-ORPHANSKU", "06/15/2026", "STR-001", "SKU-9999", "1", "185.00", "185.00", "Cash"])
        # 8. Orphan Store
        w.writerow(["SUP-ORPHANSTR", "06/15/2026", "STR-999", "SKU-0001", "1", "185.00", "185.00", "Cash"])

    conn = duckdb.connect(":memory:")
    init_warehouse(conn)
    ing = ingest_to_bronze(conn, discover_raw_files(raw_dir), "run_quar")
    rules = load_dq_rules(project_root / "config" / "dq_rules.yaml")
    tr = transform_bronze_to_silver(conn, ing.ingested_hashes, rules, "run_quar")

    assert conn.execute("SELECT COUNT(*) FROM silver.sales;").fetchone()[0] == 1
    assert tr.rows_quarantined == 7

    quar_rules = {
        r[0]
        for r in conn.execute("SELECT DISTINCT rule_name FROM silver.quarantine;").fetchall()
    }
    expected_rules = {
        "sales_transaction_id_unique",
        "sales_sku_not_null",
        "sales_quantity_accepted_range",
        "sales_unit_price_accepted_range",
        "sales_sale_date_not_null",
        "sales_sku_referential_integrity",
        "sales_store_referential_integrity",
    }
    assert expected_rules.issubset(quar_rules)
    conn.close()


def test_cross_run_deduplication(tmp_path: Path, project_root: Path):
    raw_dir = tmp_path / "raw"
    write_master_files(raw_dir)
    header = ["txn_id", "sale_date", "store_code", "item_sku", "qty_sold", "unit_price_php", "total_amt_php", "payment_type"]

    with (raw_dir / "pos_supermarket_2026-06-15.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerow(["SUP-100", "06/15/2026", "STR-001", "SKU-0001", "1", "185.00", "185.00", "Cash"])

    conn = duckdb.connect(":memory:")
    init_warehouse(conn)
    rules = load_dq_rules(project_root / "config" / "dq_rules.yaml")

    ing1 = ingest_to_bronze(conn, discover_raw_files(raw_dir), "run_1")
    transform_bronze_to_silver(conn, ing1.ingested_hashes, rules, "run_1")
    assert conn.execute("SELECT COUNT(*) FROM silver.sales;").fetchone()[0] == 1

    # Second distinct file carrying the same transaction_id SUP-100 plus a new SUP-101
    with (raw_dir / "pos_supermarket_2026-06-16.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerow(["SUP-100", "06/15/2026", "STR-001", "SKU-0001", "1", "185.00", "185.00", "Cash"])
        w.writerow(["SUP-101", "06/16/2026", "STR-001", "SKU-0002", "2", "195.00", "390.00", "Cash"])

    ing2 = ingest_to_bronze(conn, discover_raw_files(raw_dir), "run_2")
    tr2 = transform_bronze_to_silver(conn, ing2.ingested_hashes, rules, "run_2")
    assert tr2.rows_quarantined == 1
    assert conn.execute("SELECT COUNT(*) FROM silver.sales;").fetchone()[0] == 2
    conn.close()
