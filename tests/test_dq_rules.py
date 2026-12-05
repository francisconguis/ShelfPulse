"""Unit tests covering every declarative Data Quality rule type and scoring."""

from __future__ import annotations

from datetime import date, timedelta

import duckdb
import pandas as pd
import pytest

from shelfpulse.dq.engine import (
    compute_dq_scores,
    evaluate_dataset_rules,
    evaluate_row_rules,
    load_dq_rules,
    persist_dq_results,
)
from shelfpulse.dq.models import DQRule
from shelfpulse.ingest import init_warehouse


def test_load_dq_rules_from_yaml(project_root):
    rules = load_dq_rules(project_root / "config" / "dq_rules.yaml")
    rule_types = {r.rule_type for r in rules}
    expected = {
        "not_null",
        "unique",
        "accepted_range",
        "accepted_values",
        "regex",
        "referential_integrity",
        "freshness",
        "volume_anomaly",
    }
    assert expected.issubset(rule_types)


def test_dq_not_null_rule():
    df = pd.DataFrame({"sku": ["SKU-0001", None, "", "   ", "SKU-0002"]})
    rule = DQRule(name="sku_nn", table="silver.sales", column="sku", rule_type="not_null", severity="error")
    out = evaluate_row_rules(df, "silver.sales", [rule])
    assert out.results[0].failed_count == 3
    assert out.results[0].passed_count == 2
    assert out.results[0].status == "FAIL"
    assert out.clean_rows == 2
    assert out.quarantined_rows == 3


def test_dq_unique_rule_in_batch_and_existing():
    df = pd.DataFrame({"transaction_id": ["T1", "T2", "T2", "T3"]})
    rule = DQRule(name="txn_uniq", table="silver.sales", column="transaction_id", rule_type="unique", severity="error")
    out = evaluate_row_rules(df, "silver.sales", [rule], existing_keys={"T3"})
    # T2 (second occurrence) and T3 (already in warehouse) fail
    assert out.results[0].failed_count == 2
    assert out.clean_rows == 2
    assert list(df[out.clean_mask]["transaction_id"]) == ["T1", "T2"]


def test_dq_accepted_range_rule():
    df = pd.DataFrame({"quantity": [1, 50, 0, -5, 501, None]})
    rule = DQRule(
        name="qty_range",
        table="silver.sales",
        column="quantity",
        rule_type="accepted_range",
        severity="error",
        params={"min_value": 1, "max_value": 500},
    )
    out = evaluate_row_rules(df, "silver.sales", [rule])
    assert out.results[0].passed_count == 2
    assert out.results[0].failed_count == 4
    assert out.results[0].status == "FAIL"


def test_dq_accepted_values_rule():
    df = pd.DataFrame({"channel": ["Supermarket", "Convenience", "E-Commerce", "Kiosk"]})
    rule = DQRule(
        name="ch_vals",
        table="silver.sales",
        column="channel",
        rule_type="accepted_values",
        severity="error",
        params={"allowed_values": ["Supermarket", "Convenience", "E-Commerce"]},
    )
    out = evaluate_row_rules(df, "silver.sales", [rule])
    assert out.results[0].passed_count == 3
    assert out.results[0].failed_count == 1
    assert out.results[0].status == "FAIL"


def test_dq_regex_rule():
    df = pd.DataFrame({"sku": ["SKU-0001", "SKU-9999", "BAD-12", "SKU-12"]})
    rule = DQRule(
        name="sku_rx",
        table="silver.sales",
        column="sku",
        rule_type="regex",
        severity="error",
        params={"pattern": r"^SKU-\d{4}$"},
    )
    out = evaluate_row_rules(df, "silver.sales", [rule])
    assert out.results[0].passed_count == 2
    assert out.results[0].failed_count == 2
    assert out.results[0].status == "FAIL"


def test_dq_referential_integrity_rule():
    df = pd.DataFrame({"sku": ["SKU-0001", "SKU-0002", "SKU-9999"]})
    rule = DQRule(
        name="sku_ri",
        table="silver.sales",
        column="sku",
        rule_type="referential_integrity",
        severity="error",
        params={"reference_table": "silver.products", "reference_column": "sku"},
    )
    ref_sets = {("silver.products", "sku"): {"SKU-0001", "SKU-0002"}}
    out = evaluate_row_rules(df, "silver.sales", [rule], reference_sets=ref_sets)
    assert out.results[0].passed_count == 2
    assert out.results[0].failed_count == 1
    assert out.quarantined_rows == 1


def test_dq_warn_severity_does_not_quarantine():
    df = pd.DataFrame({"quantity": [1, 999]})
    rule = DQRule(
        name="qty_warn",
        table="silver.sales",
        column="quantity",
        rule_type="accepted_range",
        severity="warn",
        params={"min_value": 1, "max_value": 500},
    )
    out = evaluate_row_rules(df, "silver.sales", [rule])
    assert out.results[0].status == "WARN"
    assert out.results[0].failed_count == 1
    assert out.clean_rows == 2
    assert out.quarantined_rows == 0


def test_dq_freshness_pass_and_fail():
    conn = duckdb.connect(":memory:")
    init_warehouse(conn)
    conn.execute(
        """
        INSERT INTO silver.sales VALUES
        ('T1', DATE '2026-06-14', 'STR-001', 'SKU-0001', 'Supermarket', 2, 100.0, 200.0, 'f.csv', 'r1', TIMESTAMP '2026-06-14 00:00:00');
        """
    )
    rule = DQRule(
        name="freshness_chk",
        table="silver.sales",
        column="sale_date",
        rule_type="freshness",
        severity="warn",
        params={"max_age_days": 3},
    )
    # Within 3 days -> PASS
    res_pass = evaluate_dataset_rules(conn, [rule], reference_date=date(2026, 6, 15))
    assert res_pass[0].status == "PASS"

    # 10 days stale -> WARN
    res_stale = evaluate_dataset_rules(conn, [rule], reference_date=date(2026, 6, 25))
    assert res_stale[0].status == "WARN"
    assert res_stale[0].failed_count == 1
    conn.close()


def test_dq_volume_anomaly_detects_spike():
    conn = duckdb.connect(":memory:")
    init_warehouse(conn)
    base_dt = date(2026, 6, 1)
    # 8 stable days (~10 rows/day) followed by a huge spike (120 rows)
    rows = []
    idx = 0
    for day_offset in range(9):
        dt = base_dt + timedelta(days=day_offset)
        cnt = 120 if day_offset == 8 else (10 + (day_offset % 2))
        for _ in range(cnt):
            idx += 1
            rows.append((f"T{idx}", dt, "STR-001", "SKU-0001", "Supermarket", 1, 100.0, 100.0, "f.csv", "r1", "2026-06-01 00:00:00"))
    conn.executemany("INSERT INTO silver.sales VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);", rows)

    rule = DQRule(
        name="vol_anom",
        table="silver.sales",
        column="sale_date",
        rule_type="volume_anomaly",
        severity="warn",
        params={"z_score_threshold": 2.5, "trailing_days": 7},
    )
    res = evaluate_dataset_rules(conn, [rule], reference_date=date(2026, 6, 10))
    assert res[0].status == "WARN"
    assert res[0].failed_count == 1
    conn.close()


def test_dq_score_computation_and_persistence():
    conn = duckdb.connect(":memory:")
    init_warehouse(conn)
    df = pd.DataFrame({"sku": ["SKU-0001", None, "SKU-0002", "SKU-0003"]})
    rule = DQRule(name="sku_nn", table="silver.sales", column="sku", rule_type="not_null", severity="error")
    out = evaluate_row_rules(df, "silver.sales", [rule])
    persist_dq_results(conn, "run_test_1", out.results)

    stored = conn.execute("SELECT rule, passed_count, failed_count, status FROM meta.dq_results WHERE run_id='run_test_1';").fetchone()
    assert stored == ("sku_nn", 3, 1, "FAIL")

    overall, per_table = compute_dq_scores(out.results, {"silver.sales": (4, 3)})
    assert overall == pytest.approx(75.0)
    assert per_table["silver.sales"] == pytest.approx(75.0)
    conn.close()
