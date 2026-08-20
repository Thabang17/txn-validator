"""Deterministic, explainable checks. Fast, cheap, and each flag comes with
a clear reason a merchant can understand without needing to trust a model.
"""
import pandas as pd


def find_duplicates(df: pd.DataFrame, window_minutes: int) -> pd.DataFrame:
    """Flags transactions with the same merchant+customer+amount within a
    tight time window -- classic double-charge pattern."""
    df = df.sort_values("timestamp").copy()
    flags = []

    group_cols = ["merchant_id", "customer_id", "amount"]
    for _, group in df.groupby(group_cols, dropna=False):
        if len(group) < 2:
            continue
        times = group["timestamp"].tolist()
        ids = group["transaction_id"].tolist()
        for i in range(1, len(times)):
            delta = (times[i] - times[i - 1]).total_seconds() / 60.0
            if delta <= window_minutes:
                flags.append({
                    "transaction_id": ids[i],
                    "merchant_id": group["merchant_id"].iloc[0],
                    "reason_code": "DUPLICATE",
                    "detail": f"Matches transaction {ids[i-1]} ({delta:.1f} min apart, same amount/customer)",
                    "confidence": 0.9,
                })
    return pd.DataFrame(flags)


def find_missing_or_invalid_fields(df: pd.DataFrame) -> pd.DataFrame:
    missing_currency = df["currency"].isna() | (df["currency"] == "")
    non_positive_amount = df["amount"].fillna(0) <= 0
    missing_customer = df["customer_id"].isna()

    problem_mask = missing_currency | non_positive_amount | missing_customer
    if not problem_mask.any():
        return pd.DataFrame()

    flagged = df[problem_mask].copy()

    def build_detail(row):
        problems = []
        if pd.isna(row["currency"]) or row["currency"] == "":
            problems.append("missing currency")
        if row["amount"] <= 0:
            problems.append("non-positive amount")
        if pd.isna(row["customer_id"]):
            problems.append("missing customer_id")
        return "; ".join(problems)

    flagged["detail"] = flagged.apply(build_detail, axis=1)
    flagged["reason_code"] = "DATA_MISMATCH"
    flagged["confidence"] = 0.95
    return flagged[["transaction_id", "merchant_id", "reason_code", "detail", "confidence"]]


def find_velocity_breaches(df: pd.DataFrame, window_minutes: int,
                             max_count: int, max_amount: float) -> pd.DataFrame:
    """Flags customers transacting unusually fast/high within a window --
    common fraud signal."""
    df = df.sort_values("timestamp").copy()
    flags = []

    for (merchant_id, customer_id), group in df.groupby(["merchant_id", "customer_id"], dropna=False):
        if pd.isna(customer_id):
            continue
        group = group.set_index("timestamp")
        rolling_count = group["transaction_id"].rolling(f"{window_minutes}min").count()
        rolling_amount = group["amount"].rolling(f"{window_minutes}min").sum()

        breach_mask = (rolling_count > max_count) | (rolling_amount > max_amount)
        for ts, is_breach in breach_mask.items():
            if is_breach:
                txn_id = group.loc[ts, "transaction_id"]
                if isinstance(txn_id, pd.Series):
                    txn_id = txn_id.iloc[-1]
                flags.append({
                    "transaction_id": txn_id,
                    "merchant_id": merchant_id,
                    "reason_code": "VELOCITY",
                    "detail": f"Customer exceeded {max_count} txns or {max_amount} total in {window_minutes}min window",
                    "confidence": 0.75,
                })
    return pd.DataFrame(flags)
