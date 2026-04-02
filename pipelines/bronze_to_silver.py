"""
Bronze-to-Silver pipeline.

Reads raw parquet from bronze, deduplicates, casts types, enriches with
metadata columns, validates against the silver contract, then writes to silver.
"""

from __future__ import annotations

import hashlib
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from validators.contract_validator import ContractBreachError, ContractValidator
from lineage.lineage_tracker import LineageTracker

logger = logging.getLogger(__name__)

_BRONZE_PATH = Path(os.environ.get("BRONZE_PATH", "data/bronze"))
_SILVER_PATH = Path(os.environ.get("SILVER_PATH", "data/silver"))
_CONTRACTS_PATH = Path(os.environ.get("CONTRACTS_PATH", "contracts"))


def _compute_row_hash(row: pd.Series) -> str:
    """Compute a stable MD5 hash over all values in a row."""
    row_str = "|".join(str(v) for v in row.values)
    return hashlib.md5(row_str.encode("utf-8")).hexdigest()


def _cast_silver_types(df: pd.DataFrame) -> pd.DataFrame:
    """Apply type casting for silver layer columns."""
    df = df.copy()

    # Parse order_date to timestamp
    if "order_date" in df.columns:
        df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce", utc=True)
        df["order_date"] = df["order_date"].dt.tz_localize(None)

    # Cast total_amount to float
    if "total_amount" in df.columns:
        df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce")

    # Parse _ingested_at if present
    if "_ingested_at" in df.columns:
        df["_ingested_at"] = pd.to_datetime(df["_ingested_at"], errors="coerce")

    return df


def _handle_nulls(df: pd.DataFrame, composite_key: list[str]) -> pd.DataFrame:
    """Drop rows with nulls in the composite key columns."""
    before = len(df)
    df = df.dropna(subset=composite_key)
    dropped = before - len(df)
    if dropped:
        logger.warning("Dropped %d rows with null composite key values.", dropped)
    return df


def _deduplicate(df: pd.DataFrame, composite_key: list[str]) -> pd.DataFrame:
    """Deduplicate keeping the last occurrence of each composite key."""
    before = len(df)
    df = df.drop_duplicates(subset=composite_key, keep="last")
    dupes_removed = before - len(df)
    if dupes_removed:
        logger.info("Removed %d duplicate rows.", dupes_removed)
    return df


def _add_metadata_columns(df: pd.DataFrame, source_file: str) -> pd.DataFrame:
    """Add silver metadata columns: _processed_at, _source_file, _row_hash."""
    df = df.copy()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    df["_processed_at"] = now
    df["_source_file"] = source_file

    # Only add _row_hash if not already present
    key_cols = [c for c in df.columns if not c.startswith("_")]
    df["_row_hash"] = df[key_cols].apply(_compute_row_hash, axis=1)

    # Add _ingested_at if not already in frame
    if "_ingested_at" not in df.columns:
        df["_ingested_at"] = now

    return df


def run(
    source_file: str | None = None,
    contract_name: str = "orders_silver",
    lineage_tracker: LineageTracker | None = None,
) -> pd.DataFrame:
    """
    Execute the Bronze-to-Silver pipeline.

    Args:
        source_file: Specific parquet filename in bronze to process.
                     If None, processes all .parquet files in bronze.
        contract_name: Name of the silver contract to validate against.
        lineage_tracker: Optional LineageTracker for recording lineage.

    Returns:
        The resulting silver DataFrame.

    Raises:
        ContractBreachError: If the output fails silver contract validation.
        FileNotFoundError: If no bronze parquet files are found.
    """
    bronze_path = Path(os.environ.get("BRONZE_PATH", "data/bronze"))
    silver_path = Path(os.environ.get("SILVER_PATH", "data/silver"))
    contracts_path = Path(os.environ.get("CONTRACTS_PATH", "contracts"))

    silver_path.mkdir(parents=True, exist_ok=True)

    # Discover source files
    if source_file:
        files = [bronze_path / source_file]
    else:
        files = sorted(bronze_path.glob("*.parquet"))

    if not files:
        raise FileNotFoundError(f"No parquet files found in {bronze_path}")

    logger.info("Processing %d bronze file(s) → silver.", len(files))

    frames: list[pd.DataFrame] = []
    for fpath in files:
        logger.info("Reading bronze file: %s", fpath)
        df_part = pd.read_parquet(fpath)
        df_part = _add_metadata_columns(df_part, str(fpath))
        frames.append(df_part)

    df = pd.concat(frames, ignore_index=True)
    rows_in = len(df)
    logger.info("Total rows read from bronze: %d", rows_in)

    # Load contract to get composite key
    contract_path = contracts_path / "silver" / f"{contract_name}.yaml"
    validator = ContractValidator(contract_path)
    composite_key = validator.contract.composite_key or ["order_id"]

    # Transform
    df = _handle_nulls(df, composite_key)
    df = _deduplicate(df, composite_key)
    df = _cast_silver_types(df)

    rows_out = len(df)
    logger.info("Rows after dedup/cast: %d (removed %d)", rows_out, rows_in - rows_out)

    # Validate
    try:
        report = validator.validate(df, raise_on_error=True)
        validation_status = "passed"
        logger.info(
            "Silver contract validation passed: %d passed, %d warnings.",
            report.passed,
            report.warnings,
        )
    except ContractBreachError as exc:
        validation_status = "failed"
        logger.error("Silver contract breach: %s", exc)
        if lineage_tracker:
            lineage_tracker.record(
                source_table="orders_bronze",
                target_table="orders_silver",
                rows_in=rows_in,
                rows_out=0,
                contract_version=validator.contract.info.version,
                validation_status=validation_status,
                source_files=[str(f) for f in files],
            )
        raise

    # Write output
    out_path = silver_path / f"{contract_name}.parquet"
    df.to_parquet(out_path, index=False, engine="pyarrow")
    logger.info("Wrote silver parquet to: %s", out_path)

    # Record lineage
    if lineage_tracker:
        lineage_tracker.record(
            source_table="orders_bronze",
            target_table="orders_silver",
            rows_in=rows_in,
            rows_out=rows_out,
            contract_version=validator.contract.info.version,
            validation_status=validation_status,
            source_files=[str(f) for f in files],
        )

    return df


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    tracker = LineageTracker()
    result = run(lineage_tracker=tracker)
    print(f"Bronze→Silver complete. {len(result)} rows written.")
