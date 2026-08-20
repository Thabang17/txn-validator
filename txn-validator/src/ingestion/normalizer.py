"""Maps a validated, merchant-specific raw dataframe onto the canonical
transaction schema so downstream code never has to think about per-merchant
column names again.
"""
import pandas as pd

CANONICAL_COLUMNS = [
    "transaction_id", "merchant_id", "timestamp", "amount",
    "currency", "customer_id", "payment_method", "status",
]


def normalize(df: pd.DataFrame, column_map: dict, merchant_id: str,
              timestamp_format: str, source_file: str) -> pd.DataFrame:
    renamed = df.rename(columns=column_map)
    renamed = renamed[[c for c in CANONICAL_COLUMNS if c in renamed.columns]]

    # merchant_id in canonical schema should be OUR merchant_id (from config),
    # not whatever the source system happens to call itself internally.
    renamed["merchant_id"] = merchant_id

    renamed["timestamp"] = pd.to_datetime(
        renamed["timestamp"], format=timestamp_format, errors="coerce"
    )
    renamed["amount"] = pd.to_numeric(renamed["amount"], errors="coerce")

    # Rows that fail basic type coercion are unusable -- drop them but the
    # caller should log the drop count, don't silently lose data without a trace.
    before = len(renamed)
    renamed = renamed.dropna(subset=["transaction_id", "timestamp", "amount"])
    dropped = before - len(renamed)

    renamed["source_file"] = source_file
    renamed.attrs["dropped_rows"] = dropped
    return renamed
