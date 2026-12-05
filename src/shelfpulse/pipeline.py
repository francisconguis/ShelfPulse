"""End-to-end medallion pipeline orchestrator with retries, observability, and DQ scoring."""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, TypeVar

import duckdb

from shelfpulse.config import GeneratorConfig, PipelineConfig
from shelfpulse.dq.engine import (
    compute_dq_scores,
    evaluate_dataset_rules,
    load_dq_rules,
    persist_dq_results,
)
from shelfpulse.generator import generate_bad_data_batch, generate_dataset
from shelfpulse.ingest import (
    DiscoveredFile,
    IngestionStats,
    discover_raw_files,
    ingest_to_bronze,
    init_warehouse,
)
from shelfpulse.storage.factory import get_storage_backend
from shelfpulse.transform import TransformStats, transform_bronze_to_silver

T = TypeVar("T")

GOLD_TABLES = [
    "gold.dim_product",
    "gold.dim_store",
    "gold.dim_date",
    "gold.fact_sales",
    "gold.daily_sales_by_category",
    "gold.sales_by_region_channel",
    "gold.top_skus",
]


@dataclass
class StepRecord:
    step_name: str
    attempt: int
    status: str
    duration_ms: float
    rows_in: int = 0
    rows_out: int = 0
    rows_quarantined: int = 0
    message: str = ""


@dataclass
class PipelineRunSummary:
    run_id: str
    status: str
    started_at: datetime
    finished_at: datetime
    duration_sec: float
    files_discovered: int = 0
    files_ingested: int = 0
    files_skipped: int = 0
    rows_in: int = 0
    rows_out: int = 0
    rows_quarantined: int = 0
    dq_score: float = 100.0
    per_table_dq_scores: dict[str, float] = field(default_factory=dict)
    dq_rules_evaluated: int = 0
    dq_rules_failed: int = 0
    dq_rules_warned: int = 0
    gold_tables_built: int = 0
    storage_backend: str = "local"
    steps: list[StepRecord] = field(default_factory=list)
    error_message: str | None = None


class ShelfPulsePipeline:
    """Orchestrates Bronze -> Silver -> DQ -> Gold -> Storage with full run observability."""

    def __init__(self, config: PipelineConfig | None = None) -> None:
        self.config = config or PipelineConfig()

    @property
    def raw_dir(self) -> Path:
        assert self.config.raw_dir is not None
        return self.config.raw_dir

    @property
    def warehouse_path(self) -> Path:
        assert self.config.warehouse_path is not None
        return self.config.warehouse_path

    @property
    def dq_rules_path(self) -> Path:
        assert self.config.dq_rules_path is not None
        return self.config.dq_rules_path

    @property
    def gold_sql_dir(self) -> Path:
        assert self.config.gold_sql_dir is not None
        return self.config.gold_sql_dir

    def reset_warehouse(self, clear_raw_data: bool = False) -> None:
        """Delete the DuckDB warehouse file (and WAL) for a clean rebuild."""
        for suffix in ("", ".wal"):
            target = Path(f"{self.warehouse_path}{suffix}")
            if target.exists():
                target.unlink()
        if clear_raw_data and self.raw_dir.exists():
            for child in self.raw_dir.iterdir():
                if child.is_file() and child.name != ".gitkeep":
                    child.unlink()

    def _connect(self) -> duckdb.DuckDBPyConnection:
        self.warehouse_path.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(self.warehouse_path))

    def _record_step(
        self,
        conn: duckdb.DuckDBPyConnection,
        run_id: str,
        step: StepRecord,
    ) -> None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        conn.execute(
            """
            INSERT INTO meta.pipeline_steps (
                run_id, step_name, attempt, status, duration_ms,
                rows_in, rows_out, rows_quarantined, message, recorded_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            [
                run_id,
                step.step_name,
                step.attempt,
                step.status,
                round(step.duration_ms, 2),
                step.rows_in,
                step.rows_out,
                step.rows_quarantined,
                step.message,
                now,
            ],
        )

    def _execute_step(
        self,
        conn: duckdb.DuckDBPyConnection,
        run_id: str,
        step_name: str,
        fn: Callable[[], tuple[T, dict[str, Any]]],
        steps_log: list[StepRecord],
    ) -> T:
        """Run a pipeline step with exponential backoff retry (max_retries attempts)."""
        last_exc: Exception | None = None
        for attempt in range(1, self.config.max_retries + 1):
            t0 = time.perf_counter()
            try:
                result, metrics = fn()
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                rec = StepRecord(
                    step_name=step_name,
                    attempt=attempt,
                    status="SUCCESS",
                    duration_ms=elapsed_ms,
                    rows_in=int(metrics.get("rows_in", 0)),
                    rows_out=int(metrics.get("rows_out", 0)),
                    rows_quarantined=int(metrics.get("rows_quarantined", 0)),
                    message=str(metrics.get("message", "")),
                )
                self._record_step(conn, run_id, rec)
                steps_log.append(rec)
                return result
            except Exception as exc:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                last_exc = exc
                rec = StepRecord(
                    step_name=step_name,
                    attempt=attempt,
                    status="FAILED",
                    duration_ms=elapsed_ms,
                    message=f"{type(exc).__name__}: {exc}",
                )
                self._record_step(conn, run_id, rec)
                steps_log.append(rec)
                if attempt < self.config.max_retries:
                    delay = self.config.retry_base_delay_sec * (2 ** (attempt - 1))
                    if delay > 0:
                        time.sleep(delay)

        assert last_exc is not None
        raise last_exc

    def _build_gold_layer(self, conn: duckdb.DuckDBPyConnection) -> int:
        sql_files = sorted(self.gold_sql_dir.glob("*.sql"))
        for sql_file in sql_files:
            query = sql_file.read_text(encoding="utf-8")
            conn.execute(query)
        return len(sql_files)

    def run(
        self,
        inject_bad_data: bool = False,
        reset: bool = False,
        auto_generate_if_empty: bool = True,
        reference_date: date | None = None,
        seed: int = 42,
    ) -> PipelineRunSummary:
        """Execute the full medallion pipeline end-to-end."""
        if reset:
            self.reset_warehouse(clear_raw_data=False)

        # Auto-generate baseline synthetic data if raw directory has no source files
        existing_raw = discover_raw_files(self.raw_dir)
        if not existing_raw and auto_generate_if_empty:
            gen_cfg = GeneratorConfig(
                seed=seed,
                reference_date=reference_date or date.today(),
            )
            generate_dataset(self.raw_dir, gen_cfg)

        if inject_bad_data:
            generate_bad_data_batch(
                self.raw_dir,
                reference_date=reference_date or date.today(),
            )

        run_id = f"run_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        started_at = datetime.now(timezone.utc).replace(tzinfo=None)
        t_start = time.perf_counter()
        steps_log: list[StepRecord] = []

        conn = self._connect()
        try:
            init_warehouse(conn)
            conn.execute(
                """
                INSERT INTO meta.pipeline_runs (run_id, started_at, status)
                VALUES (?, ?, 'RUNNING');
                """,
                [run_id, started_at],
            )

            # Step 1: Discover raw files
            discovered: list[DiscoveredFile] = self._execute_step(
                conn,
                run_id,
                "discover_files",
                lambda: (
                    (files := discover_raw_files(self.raw_dir)),
                    {"rows_out": len(files), "message": f"Discovered {len(files)} raw files"},
                ),
                steps_log,
            )

            # Step 2: Bronze ingestion (SHA-256 idempotent)
            def _step_ingest() -> tuple[IngestionStats, dict[str, Any]]:
                ing = ingest_to_bronze(conn, discovered, run_id)
                return ing, {
                    "rows_in": ing.rows_ingested,
                    "rows_out": ing.rows_ingested,
                    "message": (
                        f"Ingested {ing.files_ingested} files ({ing.rows_ingested} rows), "
                        f"skipped {ing.files_skipped} already-ingested files"
                    ),
                }

            ing_stats: IngestionStats = self._execute_step(
                conn, run_id, "ingest_bronze", _step_ingest, steps_log
            )

            # Load declarative DQ rules
            rules = load_dq_rules(self.dq_rules_path)

            # Step 3: Silver transformation + row-level DQ + quarantine routing
            def _step_transform() -> tuple[TransformStats, dict[str, Any]]:
                tr = transform_bronze_to_silver(conn, ing_stats.ingested_hashes, rules, run_id)
                return tr, {
                    "rows_in": tr.rows_in,
                    "rows_out": tr.rows_out,
                    "rows_quarantined": tr.rows_quarantined,
                    "message": (
                        f"Standardized {tr.rows_in} rows -> {tr.rows_out} clean, "
                        f"{tr.rows_quarantined} quarantined"
                    ),
                }

            tr_stats: TransformStats = self._execute_step(
                conn, run_id, "transform_silver", _step_transform, steps_log
            )

            # Step 4: Dataset-level DQ checks + score computation & persistence
            def _step_dq() -> tuple[tuple[float, dict[str, float], list[Any]], dict[str, Any]]:
                dataset_results = evaluate_dataset_rules(
                    conn, rules, reference_date=reference_date or date.today()
                )
                all_results = tr_stats.dq_results + dataset_results
                persist_dq_results(conn, run_id, all_results)
                overall_score, table_scores = compute_dq_scores(
                    all_results, tr_stats.table_row_totals
                )
                failed = sum(1 for r in all_results if r.status == "FAIL")
                warned = sum(1 for r in all_results if r.status == "WARN")
                return (overall_score, table_scores, all_results), {
                    "rows_in": tr_stats.rows_in,
                    "rows_out": tr_stats.rows_out,
                    "rows_quarantined": tr_stats.rows_quarantined,
                    "message": (
                        f"DQ Score={overall_score:.2f}% | "
                        f"rules={len(all_results)}, fail={failed}, warn={warned}"
                    ),
                }

            dq_score, table_scores, all_dq_results = self._execute_step(
                conn, run_id, "data_quality_checks", _step_dq, steps_log
            )

            # Step 5: Build Gold star schema and marts from SQL files
            def _step_gold() -> tuple[int, dict[str, Any]]:
                built = self._build_gold_layer(conn)
                fact_cnt = conn.execute("SELECT COUNT(*) FROM gold.fact_sales;").fetchone()[0]
                return built, {
                    "rows_out": int(fact_cnt),
                    "message": f"Executed {built} Gold SQL models ({fact_cnt} fact_sales rows)",
                }

            gold_built: int = self._execute_step(conn, run_id, "build_gold", _step_gold, steps_log)

            # Step 6: Publish Gold tables via configured storage adapter
            def _step_publish() -> tuple[dict[str, str], dict[str, Any]]:
                backend = get_storage_backend(self.config.storage)
                published = backend.publish_gold_tables(conn, GOLD_TABLES)
                return published, {
                    "rows_out": len(published),
                    "message": f"Published {len(published)} Gold tables via '{backend.name}' backend",
                }

            self._execute_step(conn, run_id, "publish_gold", _step_publish, steps_log)

            # Step 7: Write run summary
            finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
            duration_sec = round(time.perf_counter() - t_start, 3)

            step_payload = [
                {
                    "step": s.step_name,
                    "attempt": s.attempt,
                    "status": s.status,
                    "duration_ms": round(s.duration_ms, 2),
                    "rows_in": s.rows_in,
                    "rows_out": s.rows_out,
                    "rows_quarantined": s.rows_quarantined,
                    "message": s.message,
                }
                for s in steps_log
            ]

            conn.execute(
                """
                UPDATE meta.pipeline_runs
                SET finished_at = ?,
                    status = 'SUCCESS',
                    rows_in = ?,
                    rows_out = ?,
                    rows_quarantined = ?,
                    dq_score = ?,
                    step_details_json = ?
                WHERE run_id = ?;
                """,
                [
                    finished_at,
                    ing_stats.rows_ingested,
                    tr_stats.rows_out,
                    tr_stats.rows_quarantined,
                    dq_score,
                    json.dumps(step_payload),
                    run_id,
                ],
            )

            return PipelineRunSummary(
                run_id=run_id,
                status="SUCCESS",
                started_at=started_at,
                finished_at=finished_at,
                duration_sec=duration_sec,
                files_discovered=ing_stats.files_discovered,
                files_ingested=ing_stats.files_ingested,
                files_skipped=ing_stats.files_skipped,
                rows_in=ing_stats.rows_ingested,
                rows_out=tr_stats.rows_out,
                rows_quarantined=tr_stats.rows_quarantined,
                dq_score=dq_score,
                per_table_dq_scores=table_scores,
                dq_rules_evaluated=len(all_dq_results),
                dq_rules_failed=sum(1 for r in all_dq_results if r.status == "FAIL"),
                dq_rules_warned=sum(1 for r in all_dq_results if r.status == "WARN"),
                gold_tables_built=gold_built,
                storage_backend=self.config.storage.backend,
                steps=steps_log,
            )

        except Exception as exc:
            finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
            conn.execute(
                """
                UPDATE meta.pipeline_runs
                SET finished_at = ?,
                    status = 'FAILED',
                    error_message = ?
                WHERE run_id = ?;
                """,
                [finished_at, f"{type(exc).__name__}: {exc}", run_id],
            )
            raise
        finally:
            conn.close()
