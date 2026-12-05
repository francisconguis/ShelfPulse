"""Pydantic v2 models for ShelfPulse declarative data quality rules and results."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, Field

RuleType = Literal[
    "not_null",
    "unique",
    "accepted_range",
    "accepted_values",
    "regex",
    "referential_integrity",
    "freshness",
    "volume_anomaly",
]

Severity = Literal["error", "warn"]
RuleStatus = Literal["PASS", "WARN", "FAIL"]


class DQRule(BaseModel):
    """Single declarative data quality rule loaded from config/dq_rules.yaml."""

    name: str = Field(min_length=1)
    table: str = Field(min_length=1)
    column: str | None = None
    rule_type: RuleType
    severity: Severity = "error"
    threshold: float = Field(default=0.0, ge=0.0, le=1.0)
    params: dict[str, Any] = Field(default_factory=dict)
    description: str = ""


class DQRuleResult(BaseModel):
    """Evaluation result of a single DQ rule for a pipeline run."""

    rule: str
    table_name: str
    column_name: str | None = None
    rule_type: RuleType
    severity: Severity
    passed_count: int = Field(ge=0)
    failed_count: int = Field(ge=0)
    failure_rate: float = Field(ge=0.0, le=1.0)
    threshold: float = Field(ge=0.0, le=1.0)
    status: RuleStatus
    details: str = ""
    evaluated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc).replace(tzinfo=None)
    )


class DQSummary(BaseModel):
    """Aggregated DQ metrics for a single pipeline run."""

    run_id: str
    overall_dq_score: float = Field(ge=0.0, le=100.0)
    per_table_scores: dict[str, float] = Field(default_factory=dict)
    total_rules: int = 0
    passed_rules: int = 0
    warned_rules: int = 0
    failed_rules: int = 0
    results: list[DQRuleResult] = Field(default_factory=list)
