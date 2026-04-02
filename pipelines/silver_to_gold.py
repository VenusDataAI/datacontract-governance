"""
Silver-to-Gold pipeline.

Reads cleansed silver parquet, applies business aggregations,
validates against the gold contract, then writes to gold layer.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from validators.contract_validator import ContractBreachError, ContractValidator
from lineage.lineage_tracker import LineageTracker

logger = logging.getLogger(__name__)

_SILVER_PATH = Path(os.environ.get("SILVER_PATH", "data/silver"))
_GOLD_PATH = Path(os.environ.get("GOLD_PATH", "data/gold"))
_CONTRACTS_PATH = Path(os.environ.get("CONTRACTS_PATH", "contracts"))


def _aggregate_orders(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply business aggregations to produce the gold-layer orders metrics.

    Aggregation grain: region x order_date (day) x status.
    """
    df = df.copy()

    # Ensure order_date is date only (strip time component)
    if "order_date" in df.columns:
        df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce").dt.date

    # Fill missing region
    if "region" in df.columns:
        df["region"] = df["region"].fillna("UNKNOWN")
    else:
        df["region"] = "UNKNOWN"

    agg = (
        df.groupby(["region", "order_date", "status"], as_index=False)
        .agg(
            order_count=("order_id", "count"),
            total_revenue=("total_amount", "sum"),
            avg_order_value=("total_amount", "mean"),
            unique_customers=("customer_id", "nunique"),
        )
    )

    agg["_aggregated_at"] = datetime.now(timezone.utc).replace(tzinfo=None)
    return agg


def run(
    source_file: str = "orders_silver.parquet",
    contract_name: str = "orders_gold",
    silver_contract_name: str = "orders_silver",
    lineage_tracker: LineageTracker | None = None,
) -> pd.DataFrame:
    """
    Execute the Silver-to-Gold pipeline.

    Args:
        source_file: Parquet filename in silver to process.
        contract_name: Name of the gold contract to validate against.
        silver_contract_name: Used only for lineage metadata.
        lineage_tracker: Optional LineageTracker for recording lineage.

    Returns:
        The resulting gold DataFrame.

    Raises:
        ContractBreachError: If the output fails gold contract validation.
        FileNotFoundError: If the silver source file is not found.
    """
    silver_path = Path(os.environ.get("SILVER_PATH", "data/silver"))
    gold_path = Path(os.environ.get("GOLD_PATH", "data/gold"))
    contracts_path = Path(os.environ.get("CONTRACTS_PATH", "contracts"))

    gold_path.mkdir(parents=True, exist_ok=True)

    silver_file = silver_path / source_file
    if not silver_file.exists():
        raise FileNotFoundError(f"Silver source file not found: {silver_file}")

    logger.info("Reading silver parquet: %s", silver_file)
    df = pd.read_parquet(silver_file)
    rows_in = len(df)
    logger.info("Silver rows loaded: %d", rows_in)

    # Aggregate
    df_gold = _aggregate_orders(df)
    rows_out = len(df_gold)
    logger.info("Gold rows after aggregation: %d", rows_out)

    # Load contract and validate
    contract_path = contracts_path / "gold" / f"{contract_name}.yaml"
    validator = ContractValidator(contract_path)

    try:
        report = validator.validate(df_gold, raise_on_error=True)
        validation_status = "passed"
        logger.info(
            "Gold contract validation passed: %d passed, %d warnings.",
            report.passed,
            report.warnings,
        )
    except ContractBreachError as exc:
        validation_status = "failed"
        logger.error("Gold contract breach: %s", exc)
        if lineage_tracker:
            lineage_tracker.record(
                source_table="orders_silver",
                target_table="orders_gold",
                rows_in=rows_in,
                rows_out=0,
                contract_version=validator.contract.info.version,
                validation_status=validation_status,
                source_files=[str(silver_file)],
            )
        raise

    # Write output
    out_path = gold_path / f"{contract_name}.parquet"
    df_gold.to_parquet(out_path, index=False, engine="pyarrow")
    logger.info("Wrote gold parquet to: %s", out_path)

    # Record lineage
    if lineage_tracker:
        lineage_tracker.record(
            source_table="orders_silver",
            target_table="orders_gold",
            rows_in=rows_in,
            rows_out=rows_out,
            contract_version=validator.contract.info.version,
            validation_status=validation_status,
            source_files=[str(silver_file)],
        )

    return df_gold


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    tracker = LineageTracker()
    result = run(lineage_tracker=tracker)
    print(f"Silver→Gold complete. {len(result)} rows written.")
