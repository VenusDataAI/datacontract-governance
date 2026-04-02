"""Quality validator: runs data quality rules defined in a contract."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


@dataclass
class RuleResult:
    """Result of a single quality rule check."""

    rule_name: str
    rule_type: str
    column: str
    passed: bool
    severity: str
    message: str
    failing_row_count: int = 0
    offending_indices: list[int] = field(default_factory=list)


@dataclass
class QualityReport:
    """Aggregated report of all quality rule results."""

    passed: int
    failed: int
    warnings: int
    rule_results: list[RuleResult]

    @property
    def is_clean(self) -> bool:
        """True if no error-severity rules failed."""
        return all(
            r.passed or r.severity != "error"
            for r in self.rule_results
        )

    def summary(self) -> dict[str, Any]:
        """Return a serializable summary dict."""
        return {
            "passed": self.passed,
            "failed": self.failed,
            "warnings": self.warnings,
            "is_clean": self.is_clean,
            "rules": [
                {
                    "name": r.rule_name,
                    "type": r.rule_type,
                    "column": r.column,
                    "passed": r.passed,
                    "severity": r.severity,
                    "message": r.message,
                    "failing_row_count": r.failing_row_count,
                }
                for r in self.rule_results
            ],
        }


class QualityValidator:
    """
    Runs all quality rules defined in a contract against a DataFrame.

    Supported rule types:
    - not_null: column must not have null values
    - unique: column values must be unique
    - accepted_values: column values must be in a defined set
    - min: numeric column values must be >= configured minimum
    - max: numeric column values must be <= configured maximum
    - regex: string column values must match a pattern
    """

    def __init__(self, rules: list[dict[str, Any]]) -> None:
        """
        Args:
            rules: List of quality rule definitions from the contract YAML.
        """
        self.rules = rules

    def validate(self, df: pd.DataFrame) -> QualityReport:
        """
        Run all quality rules against a DataFrame.

        Args:
            df: DataFrame to validate.

        Returns:
            QualityReport with per-rule results and aggregate counts.
        """
        results: list[RuleResult] = []

        for rule in self.rules:
            result = self._evaluate_rule(df, rule)
            results.append(result)
            if result.passed:
                logger.debug("Rule PASSED: %s", result.rule_name)
            else:
                level = logging.ERROR if result.severity == "error" else logging.WARNING
                logger.log(level, "Rule FAILED: %s — %s", result.rule_name, result.message)

        passed = sum(1 for r in results if r.passed)
        failed_errors = sum(1 for r in results if not r.passed and r.severity == "error")
        failed_warnings = sum(1 for r in results if not r.passed and r.severity == "warning")

        return QualityReport(
            passed=passed,
            failed=failed_errors,
            warnings=failed_warnings,
            rule_results=results,
        )

    def _evaluate_rule(self, df: pd.DataFrame, rule: dict[str, Any]) -> RuleResult:
        """Dispatch to the appropriate rule evaluation method."""
        rule_name = rule.get("name", "unnamed")
        rule_type = rule.get("type", "unknown")
        column = rule.get("column", "")
        severity = rule.get("severity", "error")
        config = rule.get("config", {})

        # Column must exist for column-level rules
        if column and column not in df.columns:
            return RuleResult(
                rule_name=rule_name,
                rule_type=rule_type,
                column=column,
                passed=False,
                severity=severity,
                message=f"Column '{column}' not found in DataFrame.",
            )

        dispatch = {
            "not_null": self._check_not_null,
            "unique": self._check_unique,
            "accepted_values": self._check_accepted_values,
            "min": self._check_min,
            "max": self._check_max,
            "regex": self._check_regex,
        }

        handler = dispatch.get(rule_type)
        if handler is None:
            logger.warning("Unknown rule type '%s' — skipping.", rule_type)
            return RuleResult(
                rule_name=rule_name,
                rule_type=rule_type,
                column=column,
                passed=True,
                severity=severity,
                message=f"Rule type '{rule_type}' not implemented — skipped.",
            )

        return handler(df, rule_name, column, severity, config)

    def _check_not_null(
        self,
        df: pd.DataFrame,
        rule_name: str,
        column: str,
        severity: str,
        config: dict[str, Any],
    ) -> RuleResult:
        mask = df[column].isnull()
        failing = mask[mask].index.tolist()
        passed = len(failing) == 0
        return RuleResult(
            rule_name=rule_name,
            rule_type="not_null",
            column=column,
            passed=passed,
            severity=severity,
            message=(
                "OK" if passed else f"{len(failing)} null value(s) found in '{column}'."
            ),
            failing_row_count=len(failing),
            offending_indices=failing[:100],
        )

    def _check_unique(
        self,
        df: pd.DataFrame,
        rule_name: str,
        column: str,
        severity: str,
        config: dict[str, Any],
    ) -> RuleResult:
        dupes = df[df[column].duplicated(keep=False)]
        failing = dupes.index.tolist()
        passed = len(failing) == 0
        return RuleResult(
            rule_name=rule_name,
            rule_type="unique",
            column=column,
            passed=passed,
            severity=severity,
            message=(
                "OK" if passed else f"{len(failing)} duplicate value(s) found in '{column}'."
            ),
            failing_row_count=len(failing),
            offending_indices=failing[:100],
        )

    def _check_accepted_values(
        self,
        df: pd.DataFrame,
        rule_name: str,
        column: str,
        severity: str,
        config: dict[str, Any],
    ) -> RuleResult:
        allowed = set(config.get("values", []))
        mask = ~df[column].isin(allowed) & df[column].notna()
        failing = df[mask].index.tolist()
        passed = len(failing) == 0
        bad_values = df.loc[mask, column].unique().tolist()[:10]
        return RuleResult(
            rule_name=rule_name,
            rule_type="accepted_values",
            column=column,
            passed=passed,
            severity=severity,
            message=(
                "OK"
                if passed
                else f"Unexpected values in '{column}': {bad_values}. Allowed: {sorted(allowed)}."
            ),
            failing_row_count=len(failing),
            offending_indices=failing[:100],
        )

    def _check_min(
        self,
        df: pd.DataFrame,
        rule_name: str,
        column: str,
        severity: str,
        config: dict[str, Any],
    ) -> RuleResult:
        min_val = config.get("value")
        if min_val is None:
            return RuleResult(
                rule_name=rule_name,
                rule_type="min",
                column=column,
                passed=True,
                severity=severity,
                message="No min value configured — skipped.",
            )
        try:
            numeric = pd.to_numeric(df[column], errors="coerce")
            mask = numeric < min_val
            failing = df[mask & numeric.notna()].index.tolist()
            passed = len(failing) == 0
            return RuleResult(
                rule_name=rule_name,
                rule_type="min",
                column=column,
                passed=passed,
                severity=severity,
                message=(
                    "OK"
                    if passed
                    else f"{len(failing)} value(s) in '{column}' below min {min_val}."
                ),
                failing_row_count=len(failing),
                offending_indices=failing[:100],
            )
        except Exception as exc:
            return RuleResult(
                rule_name=rule_name,
                rule_type="min",
                column=column,
                passed=False,
                severity=severity,
                message=f"Error evaluating min rule: {exc}",
            )

    def _check_max(
        self,
        df: pd.DataFrame,
        rule_name: str,
        column: str,
        severity: str,
        config: dict[str, Any],
    ) -> RuleResult:
        max_val = config.get("value")
        if max_val is None:
            return RuleResult(
                rule_name=rule_name,
                rule_type="max",
                column=column,
                passed=True,
                severity=severity,
                message="No max value configured — skipped.",
            )
        try:
            numeric = pd.to_numeric(df[column], errors="coerce")
            mask = numeric > max_val
            failing = df[mask & numeric.notna()].index.tolist()
            passed = len(failing) == 0
            return RuleResult(
                rule_name=rule_name,
                rule_type="max",
                column=column,
                passed=passed,
                severity=severity,
                message=(
                    "OK"
                    if passed
                    else f"{len(failing)} value(s) in '{column}' above max {max_val}."
                ),
                failing_row_count=len(failing),
                offending_indices=failing[:100],
            )
        except Exception as exc:
            return RuleResult(
                rule_name=rule_name,
                rule_type="max",
                column=column,
                passed=False,
                severity=severity,
                message=f"Error evaluating max rule: {exc}",
            )

    def _check_regex(
        self,
        df: pd.DataFrame,
        rule_name: str,
        column: str,
        severity: str,
        config: dict[str, Any],
    ) -> RuleResult:
        pattern = config.get("pattern", "")
        try:
            compiled = re.compile(pattern)
            mask = ~df[column].astype(str).str.match(compiled) & df[column].notna()
            failing = df[mask].index.tolist()
            passed = len(failing) == 0
            return RuleResult(
                rule_name=rule_name,
                rule_type="regex",
                column=column,
                passed=passed,
                severity=severity,
                message=(
                    "OK"
                    if passed
                    else f"{len(failing)} value(s) in '{column}' don't match pattern '{pattern}'."
                ),
                failing_row_count=len(failing),
                offending_indices=failing[:100],
            )
        except re.error as exc:
            return RuleResult(
                rule_name=rule_name,
                rule_type="regex",
                column=column,
                passed=False,
                severity=severity,
                message=f"Invalid regex pattern '{pattern}': {exc}",
            )
