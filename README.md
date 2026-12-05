# ShelfPulse — Philippine FMCG Medallion ETL Pipeline & Data Quality Platform

[![Open in Streamlit](https://static.streamlit.io/badges/streamlit_badge_black_white.svg)](https://shelf-pulse.streamlit.app/)

**Live Dashboard:** https://shelf-pulse.streamlit.app/

> **Disclaimer:** All retail sales transactions, product catalogs, brand names, and store locations in this repository are **100% synthetic** and generated deterministically for portfolio and engineering demonstration purposes. No real trademarks or proprietary retail data are used.

**ShelfPulse** is a portfolio-grade, fully offline data engineering project demonstrating a production-style **medallion-architecture ETL pipeline** (Bronze → Silver → Gold), a **declarative YAML-driven Data Quality (DQ) framework** with quarantine routing, **SHA-256 idempotent incremental ingestion**, **step-level retry observability**, and an interactive **Streamlit + Plotly monitoring dashboard** for Philippine FMCG retail sales across Luzon, Visayas, and Mindanao.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Synthetic Raw Sources (data/raw/)"]
        S1["POS Supermarket CSV<br/>(MM/DD/YYYY)"]
        S2["POS Convenience CSV<br/>(YYYY/MM/DD)"]
        S3["E-Commerce Orders JSONL<br/>(Nested JSON + ISO-8601)"]
        S4["Master CSVs<br/>(Products & Stores)"]
    end

    subgraph Bronze["Bronze Layer (DuckDB — Append-Only)"]
        B1["bronze.*_raw tables<br/>+ source_file, file_sha256, ingested_at, run_id"]
        M1["meta.ingested_files<br/>(SHA-256 Deduplication Registry)"]
    end

    subgraph Silver["Silver Layer (Standardized & Validated)"]
        T1["Schema Unification,<br/>Multi-Format Date Parsing,<br/>Text Normalization"]
        DQ{"Declarative DQ Gate<br/>(config/dq_rules.yaml)"}
        Q1["silver.quarantine<br/>(rule_name, severity, reason, raw_payload)"]
        SV["silver.sales / silver.products / silver.stores"]
    end

    subgraph Gold["Gold Layer (sql/gold/*.sql)"]
        G1["Star Schema:<br/>dim_product, dim_store, dim_date, fact_sales"]
        G2["Analytics Marts:<br/>daily_sales_by_category,<br/>sales_by_region_channel, top_skus"]
    end

    subgraph Serving["Observability & Serving"]
        D1["Streamlit Dashboard (app.py)<br/>Overview, Runs, DQ, Quarantine, Lineage, BI"]
        ST["Storage Adapter<br/>Local Parquet (default) | BigQuery | Azure Blob"]
    end

    S1 & S2 & S3 & S4 --> B1
    B1 -.-> M1
    B1 --> T1 --> DQ
    DQ -->|"error-level fail"| Q1
    DQ -->|"pass"| SV
    SV --> G1 --> G2
    G2 --> ST
    G2 & Q1 & M1 --> D1
```

---

## Key Results (30-Day Synthetic Baseline & Bad-Data Injection)

Measured on a fresh 30-day synthetic dataset (`seed=42`, 36 SKUs across 6 FMCG categories, 28 Philippine stores across Luzon/Visayas/Mindanao, 2 simulated missing convenience days, and 2 late-arriving supermarket batches):

| Scenario | Files Ingested / Skipped | Rows Processed | Clean Rows Out | Quarantined Rows | Quarantine Rate | DQ Score |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Run 1: 30-Day Baseline** | 92 / 0 | 4,990 | 4,678 | 312 | 6.25% | **93.75%** |
| **Run 2: Idempotent Re-Run** | 0 / 92 | 0 | 0 | 0 | 0.00% | **100.00%** |
| **Run 3: `--inject-bad-data`** | 3 / 92 | 187 | 111 | 76 | 40.64% | **59.36%** |

- **Baseline defect rates injected:** ~1.2% null SKUs, ~1.5% duplicate rows, ~1.0% non-positive quantities, ~0.8% price outliers, ~0.8% invalid dates, ~1.0% orphan SKUs, ~0.8% orphan stores, ~5.0% mixed date formats (normalized cleanly), and ~6.0% dirty whitespace/casing (normalized cleanly).

---

## Design Decisions

1. **Why Medallion Architecture (Bronze → Silver → Gold)?**
   - **Bronze** preserves raw payloads as strings/JSON with lineage metadata (`source_file`, `file_sha256`, `ingested_at`, `run_id`) so malformed dates or numbers never crash ingestion and raw history is always auditable.
   - **Silver** enforces a unified schema across heterogeneous retail channels (Supermarket CSV, Convenience CSV, E-Commerce nested JSONL), normalizes whitespace/casing/dates, deduplicates transactions, and routes blocking DQ failures to `silver.quarantine` instead of silently dropping data.
   - **Gold** is rebuilt deterministically from Silver using version-controlled SQL models in `sql/gold/`, exposing a clean star schema and pre-aggregated business marts so the BI tab never queries raw or unvalidated tables.

2. **Why DuckDB?**
   - Single-file embedded OLAP warehouse (`warehouse/shelfpulse.duckdb`) with fast vectorized SQL, native Parquet export, zero server setup, zero API keys, and effortless deployment to Streamlit Community Cloud.

3. **How Idempotency Works**
   - Every discovered raw file is hashed with **SHA-256** and checked against `meta.ingested_files`. Already-ingested files are skipped before reading, guaranteeing that re-running `python -m shelfpulse run` ingests **0 duplicate rows**.
   - In addition, `silver.sales` checks `transaction_id` uniqueness both within each batch and against existing warehouse keys, quarantining cross-file duplicate transactions.

4. **Observability & Retries**
   - Every run receives a unique `run_id` recorded in `meta.pipeline_runs`. Each orchestrated step executes under an exponential-backoff retry wrapper (up to 3 attempts), logging every attempt, duration, row counts, and status into `meta.pipeline_steps`.

---

## Repository Structure

```text
ShelfPulse/
├── .github/workflows/ci.yml        # GitHub Actions CI running pytest + CLI smoke test
├── config/
│   └── dq_rules.yaml               # Declarative Data Quality rule definitions
├── sql/gold/
│   ├── 01_dim_product.sql
│   ├── 02_dim_store.sql
│   ├── 03_dim_date.sql
│   ├── 04_fact_sales.sql
│   ├── 05_mart_daily_sales_by_category.sql
│   ├── 06_mart_sales_by_region_channel.sql
│   └── 07_mart_top_skus.sql
├── src/shelfpulse/
│   ├── __main__.py                 # Rich CLI entrypoint (python -m shelfpulse)
│   ├── config.py                   # Pydantic v2 config & silver record schemas
│   ├── generator.py                # Synthetic PH FMCG data & defect generator
│   ├── ingest.py                   # Bronze append-only ingestion + SHA-256 registry
│   ├── transform.py                # Multi-channel standardization + quarantine routing
│   ├── pipeline.py                 # End-to-end orchestrator with retry & run logging
│   ├── dq/
│   │   ├── models.py               # Pydantic v2 DQ rule & result models
│   │   └── engine.py               # Row-level & dataset-level DQ evaluator + scoring
│   └── storage/
│       ├── base.py                 # StorageBackend ABC
│       ├── local.py                # Local Parquet export (default)
│       ├── cloud.py                # Optional BigQuery & Azure Blob adapters
│       └── factory.py              # SHELFPULSE_BACKEND selector
├── tests/                          # 29 offline pytest tests using temporary DuckDB
├── app.py                          # 6-tab Streamlit + Plotly monitoring dashboard
├── pyproject.toml
├── requirements.txt
└── README.md
```

---

## Running Locally

Requires **Python 3.11+**. No API keys or external services are required.

```bash
# 1. Clone and enter the repo
git clone https://github.com/francisconguis/ShelfPulse.git
cd ShelfPulse

# 2. Create and activate a virtual environment (recommended)
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# macOS / Linux:
source .venv/bin/activate

# 3. Install pinned dependencies (also installs shelfpulse in editable mode)
pip install -r requirements.txt

# 4. Run the pipeline (auto-generates 30 days of synthetic data on first run)
python -m shelfpulse run

# 5. Verify idempotency (ingests 0 files and 0 duplicate rows)
python -m shelfpulse run

# 6. Inject a high-defect batch to see DQ failures and quarantine routing
python -m shelfpulse run --inject-bad-data

# 7. Launch the Streamlit monitoring dashboard
streamlit run app.py
```

### Additional CLI Options

```bash
python -m shelfpulse run --reset              # Wipe warehouse and rebuild from raw files
python -m shelfpulse generate --days 30 --seed 42 --clean
pytest -v                                     # Run all 29 offline unit & integration tests
```

---

## Deploying to Streamlit Community Cloud

1. Push this repository to GitHub (the `.gitignore` keeps generated `data/raw/*` and `warehouse/*.duckdb` files out of git).
2. Go to [share.streamlit.io](https://share.streamlit.io) and click **New app**.
3. Select your repository, branch (`main`), and set **Main file path** to `app.py`.
4. Click **Deploy** — no secrets or environment variables are needed.
5. On first load, `app.py` automatically detects an empty warehouse, generates 30 days of synthetic Philippine FMCG data, and runs the full medallion pipeline so the dashboard is immediately populated.

---

## Optional Cloud Storage Backend

By default, `SHELFPULSE_BACKEND=local` exports Gold tables as local Parquet files under `warehouse/exports/`. To publish Gold tables to Google BigQuery or Azure Blob Storage:

### Option A: Google BigQuery
```bash
pip install google-cloud-bigquery pyarrow
export SHELFPULSE_BACKEND=bigquery
export SHELFPULSE_GCP_PROJECT="your-gcp-project-id"
export SHELFPULSE_BQ_DATASET="shelfpulse_gold"
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account.json"
python -m shelfpulse run
```

### Option B: Azure Blob Storage
```bash
pip install azure-storage-blob pyarrow
export SHELFPULSE_BACKEND=azure
export SHELFPULSE_AZURE_CONN_STR="DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;"
export SHELFPULSE_AZURE_CONTAINER="shelfpulse-gold"
python -m shelfpulse run
```

---

## Declarative Data Quality Rule Reference

All rules are defined in [config/dq_rules.yaml](config/dq_rules.yaml) and evaluated automatically on every run, with results stored in `meta.dq_results`.

| Rule Type | Scope | Behavior | Example Rules in `config/dq_rules.yaml` |
| :--- | :--- | :--- | :--- |
| `not_null` | Row-level | Blocks & quarantines null/blank values | `sales_sku_not_null`, `sales_sale_date_not_null`, `sales_store_id_not_null` |
| `unique` | Row-level | Blocks in-batch and cross-run duplicate keys | `sales_transaction_id_unique` |
| `accepted_range` | Row-level | Validates numeric bounds `[min_value, max_value]` | `sales_quantity_accepted_range` (1–500), `sales_unit_price_accepted_range` (₱5–₱5,000) |
| `accepted_values` | Row-level | Enforces enumerated domain values | `sales_channel_accepted_values` (`Supermarket`, `Convenience`, `E-Commerce`) |
| `regex` | Row-level | Enforces canonical identifier format | `sales_sku_format_regex` (`^SKU-\d{4}$`), `sales_store_id_format_regex` (`^STR-\d{3}$`) |
| `referential_integrity` | Row-level | Validates foreign keys against master tables | `sales_sku_referential_integrity`, `sales_store_referential_integrity` |
| `freshness` | Dataset-level | Warns if `MAX(sale_date)` exceeds `max_age_days` | `sales_data_freshness` (within 3 days) |
| `volume_anomaly` | Dataset-level | Warns if daily row count z-score vs 7-day trailing mean exceeds threshold | `sales_daily_volume_anomaly` (`\|z\| > 2.5`) |
