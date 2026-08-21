"""Validates a raw merchant CSV against expectations before it's trusted
enough to normalize and load. Bad files get quarantined with a reason,
never silently dropped or partially loaded.
"""
from dataclasses import dataclass

import pandas as pd
import pandera.pandas as pa
from pandera.pandas import Column


@dataclass
class ValidationResult:
    ok: bool
    df: pd.DataFrame | None
    error: str | None


def raw_file_schema(column_map: dict) -> pa.DataFrameSchema:
    """Builds a pandera schema for the merchant's *raw* column names
    (before renaming), based on merchants.yaml column_map keys."""
    raw_columns = list(column_map.keys())
    return pa.DataFrameSchema(
        {col: Column(nullable=True) for col in raw_columns},
        strict=False,   # allow extra columns we don't care about
        coerce=False,
    )


def validate_file(path: str, column_map: dict) -> ValidationResult:
    try:
        df = pd.read_csv(path)
    except Exception as e:
        return ValidationResult(ok=False, df=None, error=f"Failed to read CSV: {e}")

    missing = [c for c in column_map.keys() if c not in df.columns]
    if missing:
        return ValidationResult(
            ok=False, df=None,
            error=f"Missing expected columns: {missing}. Found columns: {list(df.columns)}"
        )

    if df.empty:
        return ValidationResult(ok=False, df=None, error="File has no rows")

    try:
        schema = raw_file_schema(column_map)
        schema.validate(df)
    except pa.errors.SchemaError as e:
        return ValidationResult(ok=False, df=None, error=f"Schema validation failed: {e}")

    return ValidationResult(ok=True, df=df, error=None)
