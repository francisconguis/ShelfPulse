"""Silver layer transformation: schema standardization, parsing, deduplication, and quarantine routing."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

import duckdb
import pandas as pd

from shelfpulse.dq.engine import evaluate_row_rules
from shelfpulse.dq.models import DQRule, DQRuleResult

DATE_FORMATS = (
    "%Y-%m-%d",
    "%m/%d/%Y",
    "%Y/%m/%d",
    "%d-%b-%Y",
    "%d/%m/%Y",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
)


@dataclass
class TransformStats:
    rows_in: int = 0
    rows_out: int = 0
    rows_quarantined: int = 0
    dq_results: list[DQRuleResult] = field(default_factory=list)
    table_row_totals: dict[str, tuple[int, int]] = field(default_factory=dict)


def parse_flexible_date(raw_val: Any) -> date | None:
    """Parse multiple retail date/timestamp formats into a calendar date, returning None if invalid."""
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return None
    text = str(raw_val).strip()
    if not text:
        return None
    # Strip fractional seconds / timezone suffix if ISO timestamp
    if "T" in text and "." in text:
        text = text.split(".", 1)[0]
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _clean_code(raw_val: Any) -> str | None:
    """Trim whitespace and normalize uppercase for SKU/store/transaction codes."""
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return None
    text = str(raw_val).strip().upper()
    return text if text else None


def _clean_text(raw_val: Any) -> str | None:
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return None
    text = " ".join(str(raw_val).strip().split())
    return text if text else None


def _to_int(raw_val: Any) -> int | None:
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return None
    try:
        val = float(str(raw_val).strip())
        if pd.isna(val) or not val.is_integer():
            return None
        return int(val)
    except (ValueError, TypeError):
        return None


def _to_float(raw_val: Any) -> float | None:
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return None
    try:
        val = float(str(raw_val).strip())
        return None if pd.isna(val) else round(val, 2)
    except (ValueError, TypeError):
        return None


def _write_quarantine_rows(
    conn: duckdb.DuckDBPyConnection,
    run_id: str,
    source_table: str,
    df: pd.DataFrame,
    row_failures: dict[int, list[tuple[str, str, str]]],
    key_col: str,
) -> int:
    """Insert failing rows into silver.quarantine with rule metadata and JSON payload."""
    if not row_failures:
        return 0

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    records: list[tuple[Any, ...]] = []
    for idx, failures in row_failures.items():
        row_dict = df.loc[idx].to_dict()
        # Convert non-JSON-serializable values (like date/Timestamp) to string
        safe_payload = {
            k: (v.isoformat() if isinstance(v, (date, datetime)) else (None if pd.isna(v) else v))
            for k, v in row_dict.items()
        }
        payload_json = json.dumps(safe_payload, default=str)
        txn_id = safe_payload.get(key_col)
        source_file = str(safe_payload.get("source_file", "unknown"))

        # Record each blocking failure (or primary failure summary per rule)
        for rule_name, severity, reason in failures:
            records.append(
                (
                    str(uuid.uuid4()),
                    run_id,
                    source_table,
                    source_file,
                    str(txn_id) if txn_id is not None else None,
                    rule_name,
                    severity,
                    reason,
                    payload_json,
                    now,
                )
            )

    conn.executemany(
        """
        INSERT INTO silver.quarantine (
            quarantine_id, run_id, source_table, source_file, transaction_id,
            rule_name, severity, reason, raw_payload, quarantined_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """,
        records,
    )
    return len(row_failures)


def _fetch_bronze_by_hashes(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    hashes: list[str],
) -> pd.DataFrame:
    if not hashes:
        return pd.DataFrame()
    placeholders = ", ".join(["?"] * len(hashes))
    return conn.execute(
        f"SELECT * FROM {table_name} WHERE file_sha256 IN ({placeholders});",
        hashes,
    ).df()


def _transform_products(
    conn: duckdb.DuckDBPyConnection,
    hashes: list[str],
    rules: list[DQRule],
    run_id: str,
) -> tuple[int, int, int, list[DQRuleResult]]:
    raw_df = _fetch_bronze_by_hashes(conn, "bronze.products_master_raw", hashes)
    if raw_df.empty:
        return 0, 0, 0, []

    staged = pd.DataFrame(
        {
            "sku": raw_df["sku"].map(_clean_code),
            "product_name": raw_df["product_name"].map(_clean_text),
            "brand": raw_df["brand"].map(_clean_text),
            "category": raw_df["category"].map(_clean_text),
            "unit_price": raw_df["unit_price"].map(_to_float),
            "source_file": raw_df["source_file"],
        }
    ).reset_index(drop=True)

    dq_out = evaluate_row_rules(staged, "silver.products", rules)
    quarantined = _write_quarantine_rows(
        conn, run_id, "silver.products", staged, dq_out.row_failures, key_col="sku"
    )

    clean_df = staged[dq_out.clean_mask].drop_duplicates(subset=["sku"], keep="last").copy()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    if not clean_df.empty:
        clean_df["run_id"] = run_id
        clean_df["updated_at"] = now
        conn.register("_silver_products_batch", clean_df)
        conn.execute(
            """
            INSERT OR REPLACE INTO silver.products
                (sku, product_name, brand, category, unit_price, source_file, run_id, updated_at)
            SELECT sku, product_name, brand, category, unit_price, source_file, run_id, updated_at
            FROM _silver_products_batch;
            """
        )
        conn.unregister("_silver_products_batch")

    return len(staged), len(clean_df), quarantined, dq_out.results


def _transform_stores(
    conn: duckdb.DuckDBPyConnection,
    hashes: list[str],
    rules: list[DQRule],
    run_id: str,
) -> tuple[int, int, int, list[DQRuleResult]]:
    raw_df = _fetch_bronze_by_hashes(conn, "bronze.stores_master_raw", hashes)
    if raw_df.empty:
        return 0, 0, 0, []

    staged = pd.DataFrame(
        {
            "store_id": raw_df["store_id"].map(_clean_code),
            "store_name": raw_df["store_name"].map(_clean_text),
            "channel": raw_df["channel"].map(_clean_text),
            "region": raw_df["region"].map(_clean_text),
            "city": raw_df["city"].map(_clean_text),
            "source_file": raw_df["source_file"],
        }
    ).reset_index(drop=True)

    dq_out = evaluate_row_rules(staged, "silver.stores", rules)
    quarantined = _write_quarantine_rows(
        conn, run_id, "silver.stores", staged, dq_out.row_failures, key_col="store_id"
    )

    clean_df = staged[dq_out.clean_mask].drop_duplicates(subset=["store_id"], keep="last").copy()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    if not clean_df.empty:
        clean_df["run_id"] = run_id
        clean_df["updated_at"] = now
        conn.register("_silver_stores_batch", clean_df)
        conn.execute(
            """
            INSERT OR REPLACE INTO silver.stores
                (store_id, store_name, channel, region, city, source_file, run_id, updated_at)
            SELECT store_id, store_name, channel, region, city, source_file, run_id, updated_at
            FROM _silver_stores_batch;
            """
        )
        conn.unregister("_silver_stores_batch")

    return len(staged), len(clean_df), quarantined, dq_out.results


def _standardize_supermarket(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    qty = df["qty_sold"].map(_to_int)
    price = df["unit_price_php"].map(_to_float)
    gross = [
        round(q * p, 2) if (q is not None and p is not None) else None
        for q, p in zip(qty, price)
    ]
    return pd.DataFrame(
        {
            "transaction_id": df["txn_id"].map(_clean_code),
            "sale_date": df["sale_date"].map(parse_flexible_date),
            "store_id": df["store_code"].map(_clean_code),
            "sku": df["item_sku"].map(_clean_code),
            "channel": "Supermarket",
            "quantity": qty,
            "unit_price": price,
            "gross_amount": gross,
            "source_file": df["source_file"],
        }
    )


def _standardize_convenience(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    qty = df["units"].map(_to_int)
    price = df["price_per_unit"].map(_to_float)
    gross = [
        round(q * p, 2) if (q is not None and p is not None) else None
        for q, p in zip(qty, price)
    ]
    return pd.DataFrame(
        {
            "transaction_id": df["receipt_no"].map(_clean_code),
            "sale_date": df["transaction_dt"].map(parse_flexible_date),
            "store_id": df["branch_id"].map(_clean_code),
            "sku": df["sku_code"].map(_clean_code),
            "channel": "Convenience",
            "quantity": qty,
            "unit_price": price,
            "gross_amount": gross,
            "source_file": df["source_file"],
        }
    )


def _standardize_ecommerce(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for raw_json, source_file in zip(df["raw_json"], df["source_file"]):
        try:
            obj = json.loads(raw_json)
        except (json.JSONDecodeError, TypeError):
            rows.append(
                {
                    "transaction_id": None,
                    "sale_date": None,
                    "store_id": None,
                    "sku": None,
                    "channel": "E-Commerce",
                    "quantity": None,
                    "unit_price": None,
                    "gross_amount": None,
                    "source_file": source_file,
                }
            )
            continue

        fulfillment = obj.get("fulfillment") or {}
        line_item = obj.get("line_item") or {}
        qty = _to_int(line_item.get("quantity"))
        price = _to_float(line_item.get("unit_price"))
        discount = _to_float(line_item.get("discount_php")) or 0.0
        gross = (
            round(max(0.01, (qty * price) - discount), 2)
            if (qty is not None and price is not None and qty > 0 and price > 0)
            else None
        )

        rows.append(
            {
                "transaction_id": _clean_code(obj.get("order_id")),
                "sale_date": parse_flexible_date(obj.get("order_timestamp")),
                "store_id": _clean_code(fulfillment.get("store_id")),
                "sku": _clean_code(line_item.get("sku")),
                "channel": "E-Commerce",
                "quantity": qty,
                "unit_price": price,
                "gross_amount": gross,
                "source_file": source_file,
            }
        )

    return pd.DataFrame(rows)


def transform_bronze_to_silver(
    conn: duckdb.DuckDBPyConnection,
    ingested_hashes: list[str],
    rules: list[DQRule],
    run_id: str,
) -> TransformStats:
    """Standardize newly ingested bronze data into silver tables with DQ-driven quarantine routing."""
    stats = TransformStats()
    if not ingested_hashes:
        return stats

    # 1. Master tables first so referential integrity sets are up to date
    p_in, p_out, p_quar, p_res = _transform_products(conn, ingested_hashes, rules, run_id)
    s_in, s_out, s_quar, s_res = _transform_stores(conn, ingested_hashes, rules, run_id)

    stats.rows_in += p_in + s_in
    stats.rows_out += p_out + s_out
    stats.rows_quarantined += p_quar + s_quar
    stats.dq_results.extend(p_res)
    stats.dq_results.extend(s_res)
    if p_in > 0:
        stats.table_row_totals["silver.products"] = (p_in, p_out)
    if s_in > 0:
        stats.table_row_totals["silver.stores"] = (s_in, s_out)

    # 2. Standardize all 3 sales channels into unified schema
    sup_raw = _fetch_bronze_by_hashes(conn, "bronze.pos_supermarket_raw", ingested_hashes)
    cnv_raw = _fetch_bronze_by_hashes(conn, "bronze.pos_convenience_raw", ingested_hashes)
    eco_raw = _fetch_bronze_by_hashes(conn, "bronze.ecommerce_orders_raw", ingested_hashes)

    frames = [
        f
        for f in (
            _standardize_supermarket(sup_raw),
            _standardize_convenience(cnv_raw),
            _standardize_ecommerce(eco_raw),
        )
        if not f.empty
    ]

    if not frames:
        return stats

    unified_sales = pd.concat(frames, ignore_index=True)

    # Load reference sets & existing primary keys for referential integrity and cross-run deduplication
    valid_skus = {r[0] for r in conn.execute("SELECT sku FROM silver.products;").fetchall()}
    valid_stores = {r[0] for r in conn.execute("SELECT store_id FROM silver.stores;").fetchall()}
    existing_txns = {r[0] for r in conn.execute("SELECT transaction_id FROM silver.sales;").fetchall()}

    ref_sets = {
        ("silver.products", "sku"): valid_skus,
        ("silver.stores", "store_id"): valid_stores,
    }

    dq_out = evaluate_row_rules(
        unified_sales,
        "silver.sales",
        rules,
        reference_sets=ref_sets,
        existing_keys=existing_txns,
    )

    quarantined_sales = _write_quarantine_rows(
        conn,
        run_id,
        "silver.sales",
        unified_sales,
        dq_out.row_failures,
        key_col="transaction_id",
    )

    clean_sales = unified_sales[dq_out.clean_mask].copy()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    if not clean_sales.empty:
        clean_sales["quantity"] = clean_sales["quantity"].astype(int)
        clean_sales["unit_price"] = clean_sales["unit_price"].astype(float)
        clean_sales["gross_amount"] = clean_sales["gross_amount"].astype(float)
        clean_sales["run_id"] = run_id
        clean_sales["ingested_at"] = now

        conn.register("_silver_sales_batch", clean_sales)
        conn.execute(
            """
            INSERT INTO silver.sales (
                transaction_id, sale_date, store_id, sku, channel,
                quantity, unit_price, gross_amount, source_file, run_id, ingested_at
            )
            SELECT
                transaction_id, sale_date, store_id, sku, channel,
                quantity, unit_price, gross_amount, source_file, run_id, ingested_at
            FROM _silver_sales_batch;
            """
        )
        conn.unregister("_silver_sales_batch")

    stats.rows_in += len(unified_sales)
    stats.rows_out += len(clean_sales)
    stats.rows_quarantined += quarantined_sales
    stats.dq_results.extend(dq_out.results)
    stats.table_row_totals["silver.sales"] = (len(unified_sales), len(clean_sales))

    return stats
