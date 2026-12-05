"""Synthetic Philippine FMCG retail sales data generator with controlled defect injection."""

from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from shelfpulse.config import DefectRates, GeneratorConfig

# Fictional Philippine FMCG product catalog (no real trademarks)
PRODUCT_CATALOG: list[tuple[str, str, str, str, float]] = [
    # Hair Care
    ("SKU-0001", "SilkaBreeze Botanical Shampoo 350ml", "SilkaBreeze", "Hair Care", 185.00),
    ("SKU-0002", "SilkaBreeze Smooth Conditioner 350ml", "SilkaBreeze", "Hair Care", 195.00),
    ("SKU-0003", "SilkaBreeze Anti-Dandruff Sachet 12pk", "SilkaBreeze", "Hair Care", 84.00),
    ("SKU-0004", "LusterWave Keratin Hair Serum 100ml", "LusterWave", "Hair Care", 265.00),
    ("SKU-0005", "LusterWave Coconut Repair Shampoo 600ml", "LusterWave", "Hair Care", 310.00),
    ("SKU-0006", "LusterWave Daily Scalp Tonic 150ml", "LusterWave", "Hair Care", 220.00),
    # Fabric Care
    ("SKU-0007", "BangoFresh Sunburst Detergent Powder 1kg", "BangoFresh", "Fabric Care", 145.00),
    ("SKU-0008", "BangoFresh Morning Dew Fabric Softener 900ml", "BangoFresh", "Fabric Care", 160.00),
    ("SKU-0009", "BangoFresh StainLift Liquid Detergent 1.5L", "BangoFresh", "Fabric Care", 295.00),
    ("SKU-0010", "CleanLoom ColorSafe Laundry Pods 18ct", "CleanLoom", "Fabric Care", 340.00),
    ("SKU-0011", "CleanLoom Antibacterial Wash Bar 380g", "CleanLoom", "Fabric Care", 42.00),
    ("SKU-0012", "CleanLoom Gentle Baby Fabric Rinse 800ml", "CleanLoom", "Fabric Care", 175.00),
    # Oral Care
    ("SKU-0013", "BriteMint CavityGuard Toothpaste 150g", "BriteMint", "Oral Care", 115.00),
    ("SKU-0014", "BriteMint Herbal Fresh Toothpaste 100g", "BriteMint", "Oral Care", 85.00),
    ("SKU-0015", "BriteMint CoolBlast Mouthwash 500ml", "BriteMint", "Oral Care", 210.00),
    ("SKU-0016", "PearlShield Charcoal Whitening Paste 120g", "PearlShield", "Oral Care", 155.00),
    ("SKU-0017", "PearlShield Soft-Bristle Toothbrush 3pk", "PearlShield", "Oral Care", 135.00),
    ("SKU-0018", "PearlShield Mint Dental Floss 50m", "PearlShield", "Oral Care", 95.00),
    # Baby Care
    ("SKU-0019", "TinyCloud Breathable Diapers Medium 36ct", "TinyCloud", "Baby Care", 385.00),
    ("SKU-0020", "TinyCloud Overnight Pants Large 30ct", "TinyCloud", "Baby Care", 420.00),
    ("SKU-0021", "TinyCloud Aloe Baby Wipes 80s", "TinyCloud", "Baby Care", 88.00),
    ("SKU-0022", "GentleNest Tear-Free Baby Wash 400ml", "GentleNest", "Baby Care", 245.00),
    ("SKU-0023", "GentleNest Oat Milk Baby Lotion 250ml", "GentleNest", "Baby Care", 215.00),
    ("SKU-0024", "GentleNest Rash Relief Balm 75g", "GentleNest", "Baby Care", 190.00),
    # Feminine Care
    ("SKU-0025", "AuraSoft Cotton Wing Pads 16ct", "AuraSoft", "Feminine Care", 98.00),
    ("SKU-0026", "AuraSoft Overnight Ultra Pads 8ct", "AuraSoft", "Feminine Care", 112.00),
    ("SKU-0027", "AuraSoft Daily Pantyliners 40ct", "AuraSoft", "Feminine Care", 82.00),
    ("SKU-0028", "PureBloom Chamomile Feminine Wash 150ml", "PureBloom", "Feminine Care", 148.00),
    ("SKU-0029", "PureBloom Cooling Comfort Pads 16ct", "PureBloom", "Feminine Care", 105.00),
    ("SKU-0030", "PureBloom Sensitive Care Wash 250ml", "PureBloom", "Feminine Care", 210.00),
    # Grooming
    ("SKU-0031", "EdgeCraft Twin-Blade Razors 5pk", "EdgeCraft", "Grooming", 130.00),
    ("SKU-0032", "EdgeCraft Aloe Shave Foam 200ml", "EdgeCraft", "Grooming", 175.00),
    ("SKU-0033", "EdgeCraft Precision Cartridge Refill 4ct", "EdgeCraft", "Grooming", 390.00),
    ("SKU-0034", "VigorBlade Cooling Aftershave Gel 100ml", "VigorBlade", "Grooming", 225.00),
    ("SKU-0035", "VigorBlade Charcoal Face Wash 100g", "VigorBlade", "Grooming", 165.00),
    ("SKU-0036", "VigorBlade Matte Hair Clay 80g", "VigorBlade", "Grooming", 195.00),
]

# Fictional Philippine retail stores across Luzon, Visayas, Mindanao
STORE_CATALOG: list[tuple[str, str, str, str, str]] = [
    # Supermarket (12 stores)
    ("STR-001", "Mabuhay Mart Makati Central", "Supermarket", "Luzon", "Makati"),
    ("STR-002", "Mabuhay Mart Quezon City North", "Supermarket", "Luzon", "Quezon City"),
    ("STR-003", "Bayanihan Grocer Pasig Ortigas", "Supermarket", "Luzon", "Pasig"),
    ("STR-004", "Bayanihan Grocer Pampanga Clark", "Supermarket", "Luzon", "Angeles"),
    ("STR-005", "SunPeak Supermarket Laguna Sta. Rosa", "Supermarket", "Luzon", "Santa Rosa"),
    ("STR-006", "Visayan FreshMart Cebu Ayala", "Supermarket", "Visayas", "Cebu City"),
    ("STR-007", "Visayan FreshMart Iloilo Mandurriao", "Supermarket", "Visayas", "Iloilo City"),
    ("STR-008", "IslandChoice Grocer Bacolod Lacson", "Supermarket", "Visayas", "Bacolod"),
    ("STR-009", "IslandChoice Grocer Tacloban Bay", "Supermarket", "Visayas", "Tacloban"),
    ("STR-010", "Mindanao ValueMart Davao Ecoland", "Supermarket", "Mindanao", "Davao City"),
    ("STR-011", "Mindanao ValueMart CDO Limketkai", "Supermarket", "Mindanao", "Cagayan de Oro"),
    ("STR-012", "SouthernHarvest Market GenSan", "Supermarket", "Mindanao", "General Santos"),
    # Convenience (10 stores)
    ("STR-013", "QuickTinda BGC High Street", "Convenience", "Luzon", "Taguig"),
    ("STR-014", "QuickTinda Baguio Session Rd", "Convenience", "Luzon", "Baguio"),
    ("STR-015", "KantoExpress Cavite Imus", "Convenience", "Luzon", "Imus"),
    ("STR-016", "KantoExpress Batangas Lipa", "Convenience", "Luzon", "Lipa"),
    ("STR-017", "QuickTinda Cebu IT Park", "Convenience", "Visayas", "Cebu City"),
    ("STR-018", "KantoExpress Dumaguete Blvd", "Convenience", "Visayas", "Dumaguete"),
    ("STR-019", "KantoExpress Bohol Tagbilaran", "Convenience", "Visayas", "Tagbilaran"),
    ("STR-020", "QuickTinda Davao Bajada", "Convenience", "Mindanao", "Davao City"),
    ("STR-021", "KantoExpress Zamboanga Pueblo", "Convenience", "Mindanao", "Zamboanga City"),
    ("STR-022", "KantoExpress Butuan J.C. Aquino", "Convenience", "Mindanao", "Butuan"),
    # E-Commerce Fulfillment Hubs (6 stores)
    ("STR-023", "PH-Direct Hub Metro Manila", "E-Commerce", "Luzon", "Paranaque"),
    ("STR-024", "PH-Direct Hub Bulacan Marilao", "E-Commerce", "Luzon", "Marilao"),
    ("STR-025", "PH-Direct Hub Cebu Mandaue", "E-Commerce", "Visayas", "Mandaue"),
    ("STR-026", "PH-Direct Hub Iloilo Port", "E-Commerce", "Visayas", "Iloilo City"),
    ("STR-027", "PH-Direct Hub Davao Toril", "E-Commerce", "Mindanao", "Davao City"),
    ("STR-028", "PH-Direct Hub CDO Bulua", "E-Commerce", "Mindanao", "Cagayan de Oro"),
]

ORPHAN_SKUS = ["SKU-9901", "SKU-9902", "SKU-9999"]
ORPHAN_STORES = ["STR-991", "STR-999"]
PAYMENT_TYPES = ["Cash", "GCash", "Maya", "Debit Card", "Credit Card"]
CASHIER_SHIFTS = ["Morning", "Afternoon", "Graveyard"]


def _format_dirty_text(value: str, rng: random.Random, rate: float) -> str:
    """Optionally inject trailing/leading whitespace and mixed casing."""
    if rng.random() < rate:
        variant = rng.choice(["lower_pad", "upper_pad", "mixed"])
        if variant == "lower_pad":
            return f"  {value.lower()}  "
        if variant == "upper_pad":
            return f" {value.upper()}\t"
        return f" {value.capitalize()} "
    return value


def _format_date_with_defects(
    sale_dt: date,
    default_fmt: str,
    rng: random.Random,
    defects: DefectRates,
) -> str:
    """Format a date with optional invalid date or alternate valid format."""
    if rng.random() < defects.invalid_date:
        return rng.choice(["2026-02-30", "not-a-date", "99/99/2026", ""])
    if rng.random() < defects.mixed_date_format:
        alt_fmt = rng.choice(["%d-%b-%Y", "%Y-%m-%d", "%d/%m/%Y"])
        return sale_dt.strftime(alt_fmt)
    return sale_dt.strftime(default_fmt)


def write_master_files(raw_dir: Path) -> tuple[Path, Path]:
    """Write products_master.csv and stores_master.csv to raw_dir."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    products_path = raw_dir / "products_master.csv"
    stores_path = raw_dir / "stores_master.csv"

    with products_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["sku", "product_name", "brand", "category", "unit_price"])
        for row in PRODUCT_CATALOG:
            writer.writerow(row)

    with stores_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["store_id", "store_name", "channel", "region", "city"])
        for row in STORE_CATALOG:
            writer.writerow(row)

    return products_path, stores_path


def _generate_supermarket_rows(
    sale_dt: date,
    n_rows: int,
    rng: random.Random,
    defects: DefectRates,
    prefix: str = "SUP",
) -> list[dict[str, Any]]:
    stores = [s for s in STORE_CATALOG if s[2] == "Supermarket"]
    rows: list[dict[str, Any]] = []
    # Weekend uplift
    multiplier = 1.25 if sale_dt.weekday() >= 5 else 1.0
    count = max(1, int(n_rows * multiplier))

    for i in range(count):
        sku, _, _, _, base_price = rng.choice(PRODUCT_CATALOG)
        store_id = rng.choice(stores)[0]
        txn_id = f"{prefix}-{sale_dt.strftime('%Y%m%d')}-{i + 1:04d}"

        # Controlled defects
        if rng.random() < defects.null_sku:
            sku_val = ""
        elif rng.random() < defects.orphan_sku:
            sku_val = rng.choice(ORPHAN_SKUS)
        else:
            sku_val = _format_dirty_text(sku, rng, defects.dirty_whitespace_case)

        if rng.random() < defects.orphan_store:
            store_val = rng.choice(ORPHAN_STORES)
        else:
            store_val = _format_dirty_text(store_id, rng, defects.dirty_whitespace_case)

        if rng.random() < defects.non_positive_qty:
            qty = rng.choice([0, -1, -3])
        else:
            qty = rng.randint(1, 12)

        if rng.random() < defects.price_outlier:
            unit_price = round(rng.choice([base_price * 45.0, -base_price, 0.50]), 2)
        else:
            unit_price = round(base_price * rng.uniform(0.95, 1.05), 2)

        sale_date_str = _format_date_with_defects(sale_dt, "%m/%d/%Y", rng, defects)

        row = {
            "txn_id": txn_id,
            "sale_date": sale_date_str,
            "store_code": store_val,
            "item_sku": sku_val,
            "qty_sold": qty,
            "unit_price_php": unit_price,
            "total_amt_php": round(qty * unit_price, 2),
            "payment_type": rng.choice(PAYMENT_TYPES),
        }
        rows.append(row)

        if rng.random() < defects.duplicate_row:
            rows.append(dict(row))

    return rows


def _generate_convenience_rows(
    sale_dt: date,
    n_rows: int,
    rng: random.Random,
    defects: DefectRates,
    prefix: str = "CNV",
) -> list[dict[str, Any]]:
    stores = [s for s in STORE_CATALOG if s[2] == "Convenience"]
    rows: list[dict[str, Any]] = []
    multiplier = 1.15 if sale_dt.weekday() >= 4 else 1.0
    count = max(1, int(n_rows * multiplier))

    for i in range(count):
        sku, _, _, _, base_price = rng.choice(PRODUCT_CATALOG)
        store_id = rng.choice(stores)[0]
        receipt_no = f"{prefix}-{sale_dt.strftime('%Y%m%d')}-{i + 1:04d}"

        if rng.random() < defects.null_sku:
            sku_val = ""
        elif rng.random() < defects.orphan_sku:
            sku_val = rng.choice(ORPHAN_SKUS)
        else:
            sku_val = _format_dirty_text(sku, rng, defects.dirty_whitespace_case)

        if rng.random() < defects.orphan_store:
            store_val = rng.choice(ORPHAN_STORES)
        else:
            store_val = _format_dirty_text(store_id, rng, defects.dirty_whitespace_case)

        if rng.random() < defects.non_positive_qty:
            qty = rng.choice([0, -2])
        else:
            qty = rng.randint(1, 6)

        if rng.random() < defects.price_outlier:
            unit_price = round(rng.choice([9999.99, -50.00]), 2)
        else:
            # Convenience stores typically have a modest 5-12% markup
            unit_price = round(base_price * rng.uniform(1.03, 1.12), 2)

        dt_str = _format_date_with_defects(sale_dt, "%Y/%m/%d", rng, defects)

        row = {
            "receipt_no": receipt_no,
            "transaction_dt": dt_str,
            "branch_id": store_val,
            "sku_code": sku_val,
            "units": qty,
            "price_per_unit": unit_price,
            "gross_sales": round(qty * unit_price, 2),
            "cashier_shift": rng.choice(CASHIER_SHIFTS),
        }
        rows.append(row)

        if rng.random() < defects.duplicate_row:
            rows.append(dict(row))

    return rows


def _generate_ecommerce_records(
    sale_dt: date,
    n_rows: int,
    rng: random.Random,
    defects: DefectRates,
    prefix: str = "ECO",
) -> list[dict[str, Any]]:
    stores = [s for s in STORE_CATALOG if s[2] == "E-Commerce"]
    records: list[dict[str, Any]] = []
    # Payday uplift on 15th and 30th (Philippine "kinsenas/katapusan")
    multiplier = 1.40 if sale_dt.day in (15, 30, 31) else 1.0
    count = max(1, int(n_rows * multiplier))

    for i in range(count):
        sku, _, _, _, base_price = rng.choice(PRODUCT_CATALOG)
        store_id, _, _, region, city = rng.choice(stores)
        order_id = f"{prefix}-{sale_dt.strftime('%Y%m%d')}-{i + 1:04d}"

        if rng.random() < defects.null_sku:
            sku_val: str | None = None
        elif rng.random() < defects.orphan_sku:
            sku_val = rng.choice(ORPHAN_SKUS)
        else:
            sku_val = _format_dirty_text(sku, rng, defects.dirty_whitespace_case)

        if rng.random() < defects.orphan_store:
            store_val = rng.choice(ORPHAN_STORES)
        else:
            store_val = _format_dirty_text(store_id, rng, defects.dirty_whitespace_case)

        if rng.random() < defects.non_positive_qty:
            qty = rng.choice([0, -1])
        else:
            qty = rng.randint(1, 10)

        if rng.random() < defects.price_outlier:
            unit_price = round(rng.choice([12500.00, -120.00]), 2)
        else:
            unit_price = round(base_price * rng.uniform(0.92, 1.02), 2)

        if rng.random() < defects.invalid_date:
            ts_str = rng.choice(["invalid-timestamp", "2026-13-45T00:00:00"])
        else:
            hour = rng.randint(0, 23)
            minute = rng.randint(0, 59)
            second = rng.randint(0, 59)
            ts_str = datetime(sale_dt.year, sale_dt.month, sale_dt.day, hour, minute, second).isoformat()

        record = {
            "order_id": order_id,
            "order_timestamp": ts_str,
            "fulfillment": {
                "store_id": store_val,
                "warehouse_hub": f"{region}-Hub",
            },
            "customer": {
                "region": region,
                "city": city,
            },
            "line_item": {
                "sku": sku_val,
                "quantity": qty,
                "unit_price": unit_price,
                "discount_php": round(rng.choice([0.0, 10.0, 20.0, 35.0]), 2),
            },
        }
        records.append(record)

        if rng.random() < defects.duplicate_row:
            records.append(json.loads(json.dumps(record)))

    return records


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")


def generate_dataset(raw_dir: Path, config: GeneratorConfig | None = None) -> dict[str, Any]:
    """Generate 30 days of synthetic Philippine FMCG data into raw_dir.

    Returns a summary dict with file counts and row counts.
    """
    cfg = config or GeneratorConfig()
    rng = random.Random(cfg.seed)
    raw_dir.mkdir(parents=True, exist_ok=True)

    write_master_files(raw_dir)

    start_date = cfg.reference_date - timedelta(days=cfg.days - 1)
    all_dates = [start_date + timedelta(days=offset) for offset in range(cfg.days)]

    # Select missing daily files for convenience channel (never skip the latest day so freshness holds)
    candidate_missing = all_dates[:-2] if len(all_dates) > 3 else []
    missing_count = min(cfg.defects.missing_daily_files, len(candidate_missing))
    missing_conv_dates = set(rng.sample(candidate_missing, missing_count)) if missing_count > 0 else set()

    # Select late-arriving dates (emitted as separate *_late.csv files)
    candidate_late = all_dates[3:-2] if len(all_dates) > 6 else []
    late_count = min(cfg.defects.late_arriving_files, len(candidate_late))
    late_dates = set(rng.sample(candidate_late, late_count)) if late_count > 0 else set()

    files_written = 2  # products_master + stores_master
    total_rows = 0

    sup_fields = [
        "txn_id",
        "sale_date",
        "store_code",
        "item_sku",
        "qty_sold",
        "unit_price_php",
        "total_amt_php",
        "payment_type",
    ]
    cnv_fields = [
        "receipt_no",
        "transaction_dt",
        "branch_id",
        "sku_code",
        "units",
        "price_per_unit",
        "gross_sales",
        "cashier_shift",
    ]

    for dt in all_dates:
        dt_str = dt.isoformat()

        # 1. Supermarket CSV
        sup_rows = _generate_supermarket_rows(dt, cfg.supermarket_rows_per_day, rng, cfg.defects)
        _write_csv(raw_dir / f"pos_supermarket_{dt_str}.csv", sup_fields, sup_rows)
        files_written += 1
        total_rows += len(sup_rows)

        # 2. Convenience CSV (skip simulated missing days)
        if dt not in missing_conv_dates:
            cnv_rows = _generate_convenience_rows(dt, cfg.convenience_rows_per_day, rng, cfg.defects)
            _write_csv(raw_dir / f"pos_convenience_{dt_str}.csv", cnv_fields, cnv_rows)
            files_written += 1
            total_rows += len(cnv_rows)

        # 3. E-Commerce JSONL
        eco_records = _generate_ecommerce_records(dt, cfg.ecommerce_rows_per_day, rng, cfg.defects)
        _write_jsonl(raw_dir / f"ecommerce_orders_{dt_str}.json", eco_records)
        files_written += 1
        total_rows += len(eco_records)

        # 4. Late-arriving supermarket batch (transactions from 3 days earlier arriving on dt)
        if dt in late_dates:
            backfilled_dt = dt - timedelta(days=3)
            late_rows = _generate_supermarket_rows(
                backfilled_dt,
                max(8, cfg.supermarket_rows_per_day // 5),
                rng,
                cfg.defects,
                prefix="SUPL",
            )
            _write_csv(raw_dir / f"pos_supermarket_{dt_str}_late.csv", sup_fields, late_rows)
            files_written += 1
            total_rows += len(late_rows)

    return {
        "files_written": files_written,
        "total_transaction_rows": total_rows,
        "missing_convenience_days": sorted(d.isoformat() for d in missing_conv_dates),
        "late_arriving_days": sorted(d.isoformat() for d in late_dates),
        "start_date": start_date.isoformat(),
        "end_date": cfg.reference_date.isoformat(),
    }


def generate_bad_data_batch(
    raw_dir: Path,
    reference_date: date | None = None,
    batch_tag: str | None = None,
    seed: int | None = None,
) -> dict[str, Any]:
    """Drop a new high-defect batch into raw_dir to exercise DQ failures and quarantine routing."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    if not (raw_dir / "products_master.csv").exists() or not (raw_dir / "stores_master.csv").exists():
        write_master_files(raw_dir)

    ref_dt = reference_date or date.today()
    tag = batch_tag or datetime.now().strftime("%H%M%S")
    rng = random.Random(seed if seed is not None else hash(tag) & 0xFFFFFFFF)
    high_defects = DefectRates.high_defect_profile()

    sup_fields = [
        "txn_id",
        "sale_date",
        "store_code",
        "item_sku",
        "qty_sold",
        "unit_price_php",
        "total_amt_php",
        "payment_type",
    ]
    cnv_fields = [
        "receipt_no",
        "transaction_dt",
        "branch_id",
        "sku_code",
        "units",
        "price_per_unit",
        "gross_sales",
        "cashier_shift",
    ]

    dt_str = ref_dt.isoformat()
    sup_rows = _generate_supermarket_rows(ref_dt, 60, rng, high_defects, prefix=f"SUPB{tag}")
    cnv_rows = _generate_convenience_rows(ref_dt, 50, rng, high_defects, prefix=f"CNVB{tag}")
    eco_rows = _generate_ecommerce_records(ref_dt, 40, rng, high_defects, prefix=f"ECOB{tag}")

    sup_file = raw_dir / f"pos_supermarket_{dt_str}_bad_{tag}.csv"
    cnv_file = raw_dir / f"pos_convenience_{dt_str}_bad_{tag}.csv"
    eco_file = raw_dir / f"ecommerce_orders_{dt_str}_bad_{tag}.json"

    _write_csv(sup_file, sup_fields, sup_rows)
    _write_csv(cnv_file, cnv_fields, cnv_rows)
    _write_jsonl(eco_file, eco_rows)

    return {
        "files_written": 3,
        "total_rows": len(sup_rows) + len(cnv_rows) + len(eco_rows),
        "files": [sup_file.name, cnv_file.name, eco_file.name],
    }
