"""Main contract validator that orchestrates schema and quality validation."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

import pandas as pd
import yaml
from pydantic import BaseModel, Field

from validators.quality_validator import QualityReport, QualityValidator
from validators.schema_validator import SchemaValidator

logger = logging.getLogger(__name__)


class ContractBreachError(Exception):
    """Raised when a data contract is breached by hard (error-severity) failures."""

    def __init__(
        self,
        message: str,
        contract_id: str,
        layer: str,
        failed_rules: list[dict[str, Any]],
        offending_sample: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(message)
        self.contract_id = contract_id
        self.layer = layer
        self.failed_rules = failed_rules
        self.offending_sample = offending_sample or []

    def to_dict(self) -> dict[str, Any]:
        """Serialize the breach error to a dictionary for alerting."""
        return {
            "message": str(self),
            "contract_id": self.contract_id,
            "layer": self.layer,
            "failed_rules": self.failed_rules,
            "offending_sample": self.offending_sample,
        }


class ContractInfo(BaseModel):
    """Parsed contract info block."""

    title: str
    version: str
    description: str = ""
    owner: str = ""


class ContractSLA(BaseModel):
    """SLA definition within a data contract."""

    freshness_hours: int = 24
    max_row_count_drift_pct: float = 20.0
    completeness_pct: float = 95.0


class ContractMetadata(BaseModel):
    """Contract metadata."""

    layer: str
    source_system: str = ""
    source_table: str = ""
    tags: list[str] = Field(default_factory=list)
    created_at: str = ""
    updated_at: str = ""


class DataContract(BaseModel):
    """Full parsed data contract."""

    id: str
    info: ContractInfo
    schema_: list[dict[str, Any]] = Field(alias="schema", default_factory=list)
    quality: dict[str, Any] = Field(default_factory=dict)
    sla: ContractSLA = Field(default_factory=ContractSLA)
    composite_key: list[str] = Field(default_factory=list)
    metadata: ContractMetadata

    model_config = {"populate_by_name": True}


class ContractValidator:
    """
    Orchestrates full contract validation against a pandas DataFrame.

    Loads a YAML data contract and validates a DataFrame for both schema
    conformance and data quality rule compliance.
    """

    def __init__(self, contract_path: str | Path) -> None:
        """
        Initialize the validator with a path to a YAML contract file.

        Args:
            contract_path: Path to the YAML contract file.
        """
        self.contract_path = Path(contract_path)
        self.contract = self._load_contract()
        self._schema_validator = SchemaValidator(self.contract.schema_)
        self._quality_validator = QualityValidator(
            self.contract.quality.get("rules", [])
        )
        logger.info(
            "ContractValidator initialized",
            extra={
                "contract_id": self.contract.id,
                "layer": self.contract.metadata.layer,
                "path": str(self.contract_path),
            },
        )

    def _load_contract(self) -> DataContract:
        """Load and parse a YAML contract file into a DataContract model."""
        if not self.contract_path.exists():
            raise FileNotFoundError(
                f"Contract file not found: {self.contract_path}"
            )
        with open(self.contract_path, "r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh)
        return DataContract.model_validate(raw)

    def validate(
        self,
        df: pd.DataFrame,
        raise_on_error: bool = True,
    ) -> QualityReport:
        """
        Validate a DataFrame against the loaded contract.

        Args:
            df: The pandas DataFrame to validate.
            raise_on_error: If True, raise ContractBreachError on error-severity failures.

        Returns:
            A QualityReport summarizing all rule results.

        Raises:
            ContractBreachError: If raise_on_error=True and any error-severity rules fail.
        """
        logger.info(
            "Starting contract validation",
            extra={
                "contract_id": self.contract.id,
                "rows": len(df),
                "columns": list(df.columns),
            },
        )

        # Schema validation first
        schema_errors = self._schema_validator.validate(df)
        if schema_errors:
            error_msgs = "; ".join(schema_errors)
            logger.error("Schema validation failed: %s", error_msgs)
            if raise_on_error:
                raise ContractBreachError(
                    message=f"Schema validation failed: {error_msgs}",
                    contract_id=self.contract.id,
                    layer=self.contract.metadata.layer,
                    failed_rules=[{"type": "schema", "message": e} for e in schema_errors],
                )

        # Quality validation
        report = self._quality_validator.validate(df)
        logger.info(
            "Quality validation complete",
            extra={
                "contract_id": self.contract.id,
                "passed": report.passed,
                "failed": report.failed,
                "warnings": report.warnings,
            },
        )

        # Collect error-severity failures
        error_failures = [
            r for r in report.rule_results if not r.passed and r.severity == "error"
        ]

        if error_failures and raise_on_error:
            # Build an offending sample from the first failing rule
            offending_sample: list[dict[str, Any]] = []
            first_failure = error_failures[0]
            if first_failure.offending_indices:
                sample_idx = first_failure.offending_indices[:3]
                offending_sample = df.iloc[sample_idx].to_dict(orient="records")

            raise ContractBreachError(
                message=(
                    f"Contract '{self.contract.id}' breached: "
                    f"{len(error_failures)} error-severity rule(s) failed."
                ),
                contract_id=self.contract.id,
                layer=self.contract.metadata.layer,
                failed_rules=[
                    {
                        "rule_name": r.rule_name,
                        "column": r.column,
                        "type": r.rule_type,
                        "message": r.message,
                        "severity": r.severity,
                        "failing_row_count": r.failing_row_count,
                    }
                    for r in error_failures
                ],
                offending_sample=offending_sample,
            )

        return report

    @classmethod
    def from_layer(cls, contract_name: str, layer: str) -> "ContractValidator":
        """
        Convenience factory: load a contract by name and layer using config.

        Args:
            contract_name: Base name of the contract YAML (without extension).
            layer: Medallion layer name (bronze, silver, gold).

        Returns:
            A ContractValidator instance.
        """
        base = Path(os.environ.get("CONTRACTS_PATH", "contracts"))
        path = base / layer / f"{contract_name}.yaml"
        return cls(path)
