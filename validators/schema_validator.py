"""Schema validator: checks column names, types, and nullability."""

from __future__ import annotations

import logging
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

# Mapping from contract type strings to pandas-compatible type checks
_TYPE_MAP: dict[str, tuple[str, ...]] = {
    "string": ("object", "string"),
    "integer": ("int8", "int16", "int32", "int64", "Int8", "Int16", "Int32", "Int64"),
    "long": ("int64", "Int64"),
    "double": ("float32", "float64", "Float32", "Float64"),
    "float": ("float32", "float64", "Float32", "Float64"),
    "boolean": ("bool", "boolean"),
    "timestamp": ("datetime64[ns]", "datetime64[us]", "datetime64[ms]"),
    "date": ("object", "datetime64[ns]", "datetime64[us]"),
    "bytes": ("object",),
    "array": ("object",),
    "map": ("object",),
    "record": ("object",),
}


class SchemaValidator:
    """
    Validates a DataFrame's schema against a contract schema definition.

    Checks for:
    - Missing required columns
    - Extra (unexpected) columns (warning only)
    - Type compatibility
    - Nullability constraints
    """

    def __init__(self, schema_def: list[dict[str, Any]]) -> None:
        """
        Args:
            schema_def: List of column definitions from the contract YAML.
        """
        self.schema_def = schema_def

    def validate(self, df: pd.DataFrame) -> list[str]:
        """
        Validate a DataFrame against the schema definition.

        Args:
            df: DataFrame to validate.

        Returns:
            List of error messages. Empty list means validation passed.
        """
        errors: list[str] = []
        contract_columns = {col["name"] for col in self.schema_def}
        df_columns = set(df.columns)

        # Check for missing required columns
        for col_def in self.schema_def:
            col_name = col_def["name"]
            required = col_def.get("required", False)
            if col_name not in df_columns:
                if required:
                    errors.append(f"Required column '{col_name}' is missing from DataFrame.")
                    logger.warning("Missing required column: %s", col_name)
                else:
                    logger.debug("Optional column '%s' not present — skipping.", col_name)
                continue

            # Type check
            contract_type = col_def.get("type", "string")
            actual_dtype = str(df[col_name].dtype)
            allowed_dtypes = _TYPE_MAP.get(contract_type, ("object",))
            if not any(actual_dtype.startswith(a) for a in allowed_dtypes):
                # Non-blocking warning for type mismatch — casting happens in pipeline
                logger.warning(
                    "Column '%s' type mismatch: expected %s (%s), got %s",
                    col_name,
                    contract_type,
                    allowed_dtypes,
                    actual_dtype,
                )

            # Nullability check (only for required columns)
            if required and df[col_name].isnull().any():
                null_count = df[col_name].isnull().sum()
                errors.append(
                    f"Column '{col_name}' is required (non-nullable) but has {null_count} null value(s)."
                )

        # Warn about extra columns
        extra_cols = df_columns - contract_columns
        if extra_cols:
            logger.warning(
                "DataFrame has extra columns not in contract: %s", sorted(extra_cols)
            )

        return errors
