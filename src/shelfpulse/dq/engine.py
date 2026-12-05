"""Data quality rule engine supporting row-level blocking and dataset-level observability."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import yaml

from shelfpulse.dq.models import DQRule, DQRuleResult, RuleStatus

ROW_LEVEL_TYPES = {
    "not_null",
    "unique",
    "accepted_range",
    "accepted_values",
    "regex",
    "referential_integrity",
}
DATASET_LEVEL_TYPES = {"freshness", "volume_anomaly"}


@dataclass
class RowDQOutput:
    """Result of evaluating all row-level rules against a candidate DataFrame."""

    results: list[DQRuleResult] = field(default_factory=list)
    clean_mask: pd.Series = field(default_factory=lambda: pd.Series(dtype=bool))
    row_failures: dict[int, list[tuple[str, str, str]]] = field(default_factory=dict)
    evaluated_rows: int = 0
    clean_rows: int = 0
    quarantined_rows: int = 0


def load_dq_rules(yaml_path: Path) -> list[DQRule]:
    """Load and validate DQ rules from YAML configuration."""
    with yaml_path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    rules_data = raw.get("rules", [])
    return [DQRule.model_validate(item) for item in rules_data]


def _determine_status(failure_rate: float, threshold: float, severity: str) -> RuleStatus:
    if failure_rate <= threshold:
        return "PASS"
    return "FAIL" if severity == "error" else "WARN"


def _is_null_series(series: pd.Series) -> pd.Series:
    is_na = series.isna()
    if pd.api.types.is_object_dtype(series) or pd.api.types.is_string_dtype(series):
        is_blank = series.fillna("").astype(str).str.strip().eq("")
        return is_na | is_blank
    return is_na


def _evaluate_single_row_rule(
    df: pd.DataFrame,
    rule: DQRule,
    reference_sets: dict[tuple[str, str], set[str]],
    existing_keys: set[str] | None,
) -> tuple[pd.Series, str]:
    """Return (fail_mask, human_readable_reason) for one row-level rule."""
    col = rule.column
    if col is None or col not in df.columns:
        return pd.Series([True] * len(df), index=df.index), f"Column '{col}' missing from dataset"

    series = df[col]
    rt = rule.rule_type

    if rt == "not_null":
        fail_mask = _is_null_series(series)
        return fail_mask, f"Null or empty value in column '{col}'"

    if rt == "unique":
        # Non-null duplicates within batch OR already present in warehouse
        null_mask = _is_null_series(series)
        in_batch_dup = series.duplicated(keep="first") & ~null_mask
        if existing_keys:
            in_existing = series.isin(existing_keys) & ~null_mask
            fail_mask = in_batch_dup | in_existing
        else:
            fail_mask = in_batch_dup
        return fail_mask, f"Duplicate value in unique column '{col}'"

    if rt == "accepted_range":
        min_v = rule.params.get("min_value")
        max_v = rule.params.get("max_value")
        numeric = pd.to_numeric(series, errors="coerce")
        fail_mask = numeric.isna()
        if min_v is not None:
            fail_mask = fail_mask | (numeric < float(min_v))
        if max_v is not None:
            fail_mask = fail_mask | (numeric > float(max_v))
        return fail_mask, f"Value in '{col}' outside accepted range [{min_v}, {max_v}]"

    if rt == "accepted_values":
        allowed = set(rule.params.get("allowed_values", []))
        fail_mask = ~series.isin(allowed)
        return fail_mask, f"Value in '{col}' not in allowed set {sorted(allowed)}"

    if rt == "regex":
        pattern = rule.params.get("pattern", "")
        compiled = re.compile(pattern)
        null_mask = _is_null_series(series)
        # Only flag non-null values that fail regex (nulls are caught by not_null, or flagged if no not_null)
        non_matching = series.fillna("").astype(str).map(lambda v: not bool(compiled.match(v)))
        fail_mask = (~null_mask) & non_matching
        return fail_mask, f"Value in '{col}' does not match pattern '{pattern}'"

    if rt == "referential_integrity":
        ref_table = rule.params.get("reference_table", "")
        ref_col = rule.params.get("reference_column", "")
        valid_values = reference_sets.get((ref_table, ref_col), set())
        null_mask = _is_null_series(series)
        fail_mask = (~null_mask) & (~series.isin(valid_values))
        return fail_mask, f"Orphan foreign key in '{col}' not found in {ref_table}.{ref_col}"

    raise ValueError(f"Unsupported row-level rule type: {rt}")


def evaluate_row_rules(
    df: pd.DataFrame,
    table_name: str,
    rules: list[DQRule],
    reference_sets: dict[tuple[str, str], set[str]] | None = None,
    existing_keys: set[str] | None = None,
) -> RowDQOutput:
    """Evaluate all row-level rules targeting table_name."""
    ref_sets = reference_sets or {}
    applicable = [r for r in rules if r.table == table_name and r.rule_type in ROW_LEVEL_TYPES]

    n_rows = len(df)
    if n_rows == 0:
        results = [
            DQRuleResult(
                rule=r.name,
                table_name=r.table,
                column_name=r.column,
                rule_type=r.rule_type,
                severity=r.severity,
                passed_count=0,
                failed_count=0,
                failure_rate=0.0,
                threshold=r.threshold,
                status="PASS",
                details="No new rows to evaluate.",
            )
            for r in applicable
        ]
        return RowDQOutput(
            results=results,
            clean_mask=pd.Series(dtype=bool),
            row_failures={},
            evaluated_rows=0,
            clean_rows=0,
            quarantined_rows=0,
        )

    blocking_fail_mask = pd.Series(False, index=df.index)
    row_failures: dict[int, list[tuple[str, str, str]]] = {}
    results: list[DQRuleResult] = []

    for rule in applicable:
        fail_mask, reason = _evaluate_single_row_rule(df, rule, ref_sets, existing_keys)
        failed_count = int(fail_mask.sum())
        passed_count = n_rows - failed_count
        failure_rate = failed_count / n_rows
        status = _determine_status(failure_rate, rule.threshold, rule.severity)

        results.append(
            DQRuleResult(
                rule=rule.name,
                table_name=rule.table,
                column_name=rule.column,
                rule_type=rule.rule_type,
                severity=rule.severity,
                passed_count=passed_count,
                failed_count=failed_count,
                failure_rate=round(failure_rate, 6),
                threshold=rule.threshold,
                status=status,
                details=f"{failed_count} of {n_rows} rows failed ({failure_rate:.2%}).",
            )
        )

        if rule.severity == "error" and failed_count > 0:
            blocking_fail_mask = blocking_fail_mask | fail_mask
            for idx in df.index[fail_mask]:
                row_failures.setdefault(int(idx), []).append((rule.name, rule.severity, reason))

    clean_mask = ~blocking_fail_mask
    clean_rows = int(clean_mask.sum())
    quarantined_rows = n_rows - clean_rows

    return RowDQOutput(
        results=results,
        clean_mask=clean_mask,
        row_failures=row_failures,
        evaluated_rows=n_rows,
        clean_rows=clean_rows,
        quarantined_rows=quarantined_rows,
    )


def evaluate_dataset_rules(
    conn: duckdb.DuckDBPyConnection,
    rules: list[DQRule],
    reference_date: date | None = None,
) -> list[DQRuleResult]:
    """Evaluate dataset-level rules (freshness, volume_anomaly) directly against DuckDB tables."""
    ref_date = reference_date or date.today()
    applicable = [r for r in rules if r.rule_type in DATASET_LEVEL_TYPES]
    results: list[DQRuleResult] = []

    for rule in applicable:
        col = rule.column or "sale_date"

        if rule.rule_type == "freshness":
            max_age_days = int(rule.params.get("max_age_days", 3))
            row = conn.execute(f"SELECT MAX({col}) FROM {rule.table};").fetchone()
            latest_val = row[0] if row else None

            if latest_val is None:
                results.append(
                    DQRuleResult(
                        rule=rule.name,
                        table_name=rule.table,
                        column_name=col,
                        rule_type=rule.rule_type,
                        severity=rule.severity,
                        passed_count=0,
                        failed_count=1,
                        failure_rate=1.0,
                        threshold=rule.threshold,
                        status=_determine_status(1.0, rule.threshold, rule.severity),
                        details=f"Table {rule.table} is empty; cannot verify freshness.",
                    )
                )
                continue

            if isinstance(latest_val, datetime):
                latest_dt = latest_val.date()
            else:
                latest_dt = latest_val

            age_days = (ref_date - latest_dt).days
            passed = age_days <= max_age_days
            failure_rate = 0.0 if passed else 1.0
            results.append(
                DQRuleResult(
                    rule=rule.name,
                    table_name=rule.table,
                    column_name=col,
                    rule_type=rule.rule_type,
                    severity=rule.severity,
                    passed_count=1 if passed else 0,
                    failed_count=0 if passed else 1,
                    failure_rate=failure_rate,
                    threshold=rule.threshold,
                    status=_determine_status(failure_rate, rule.threshold, rule.severity),
                    details=(
                        f"Latest {col}={latest_dt.isoformat()} "
                        f"(age={age_days}d, max_allowed={max_age_days}d)."
                    ),
                )
            )

        elif rule.rule_type == "volume_anomaly":
            z_thresh = float(rule.params.get("z_score_threshold", 2.5))
            trailing_days = int(rule.params.get("trailing_days", 7))
            daily_df = conn.execute(
                f"""
                SELECT {col} AS dt, COUNT(*) AS row_cnt
                FROM {rule.table}
                WHERE {col} IS NOT NULL
                GROUP BY {col}
                ORDER BY {col} ASC;
                """
            ).df()

            if len(daily_df) < trailing_days + 1:
                results.append(
                    DQRuleResult(
                        rule=rule.name,
                        table_name=rule.table,
                        column_name=col,
                        rule_type=rule.rule_type,
                        severity=rule.severity,
                        passed_count=len(daily_df),
                        failed_count=0,
                        failure_rate=0.0,
                        threshold=rule.threshold,
                        status="PASS",
                        details=f"Insufficient history ({len(daily_df)} days) for {trailing_days}d trailing z-score.",
                    )
                )
                continue

            counts = daily_df["row_cnt"].astype(float).to_numpy()
            dates = daily_df["dt"].tolist()
            anomalies: list[str] = []
            checked = 0

            for i in range(trailing_days, len(counts)):
                window = counts[i - trailing_days : i]
                mean = float(np.mean(window))
                std = float(np.std(window, ddof=0))
                checked += 1
                if std > 0:
                    z = abs(counts[i] - mean) / std
                    if z > z_thresh:
                        anomalies.append(f"{dates[i]} (n={int(counts[i])}, z={z:.2f})")

            failed_count = len(anomalies)
            passed_count = max(0, checked - failed_count)
            failure_rate = (failed_count / checked) if checked > 0 else 0.0
            detail_msg = (
                f"{failed_count}/{checked} days exceeded |z|>{z_thresh}: " + ", ".join(anomalies[:5])
                if anomalies
                else f"All {checked} checked days within |z|<={z_thresh} of {trailing_days}d trailing mean."
            )
            results.append(
                DQRuleResult(
                    rule=rule.name,
                    table_name=rule.table,
                    column_name=col,
                    rule_type=rule.rule_type,
                    severity=rule.severity,
                    passed_count=passed_count,
                    failed_count=failed_count,
                    failure_rate=round(failure_rate, 6),
                    threshold=rule.threshold,
                    status=_determine_status(failure_rate, rule.threshold, rule.severity),
                    details=detail_msg,
                )
            )

    return results


def persist_dq_results(
    conn: duckdb.DuckDBPyConnection,
    run_id: str,
    results: list[DQRuleResult],
) -> None:
    """Persist evaluated DQ rule results into meta.dq_results."""
    if not results:
        return
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (
            run_id,
            r.rule,
            r.table_name,
            r.column_name,
            r.rule_type,
            r.severity,
            r.passed_count,
            r.failed_count,
            r.failure_rate,
            r.threshold,
            r.status,
            r.details,
            r.evaluated_at or now,
        )
        for r in results
    ]
    conn.executemany(
        """
        INSERT INTO meta.dq_results (
            run_id, rule, table_name, column_name, rule_type, severity,
            passed_count, failed_count, failure_rate, threshold, status, details, evaluated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """,
        rows,
    )


def compute_dq_scores(
    results: list[DQRuleResult],
    table_row_totals: dict[str, tuple[int, int]],
) -> tuple[float, dict[str, float]]:
    """Compute overall DQ score and per-table DQ scores (% of records passing all error-level rules).

    table_row_totals maps table_name -> (evaluated_rows, clean_rows).
    """
    per_table_scores: dict[str, float] = {}
    total_eval = 0
    total_clean = 0

    for tbl, (ev, cl) in table_row_totals.items():
        if ev > 0:
            per_table_scores[tbl] = round((cl / ev) * 100.0, 2)
            total_eval += ev
            total_clean += cl
        else:
            per_table_scores[tbl] = 100.0

    # Include any tables present only in rule results
    for r in results:
        if r.table_name not in per_table_scores:
            total = r.passed_count + r.failed_count
            per_table_scores[r.table_name] = round((r.passed_count / total) * 100.0, 2) if total > 0 else 100.0

    overall = round((total_clean / total_eval) * 100.0, 2) if total_eval > 0 else 100.0
    return overall, per_table_scores
