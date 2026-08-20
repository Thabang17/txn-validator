"""Detection checks specific to card-switch data that a generic transaction
schema doesn't capture: response codes, timeouts, reversals, terminal-level
patterns. Runs alongside the generic rules/statistical checks, not instead
of them.
"""
import numpy as np
import pandas as pd


def find_no_response(df: pd.DataFrame) -> pd.DataFrame:
    """Requests that never got a response -- system/network timeouts.
    Real infrastructure signal, not a duplicate or fraud pattern."""
    flags = []
    no_resp = df[~df["has_response"]]
    for _, row in no_resp.iterrows():
        flags.append({
            "transaction_id": row["transaction_id"],
            "merchant_id": row["merchant_id"],
            "reason_code": "NO_RESPONSE",
            "detail": f"Request on terminal {row['terminal_id']} never received a response (possible timeout)",
            "confidence": 0.85,
        })
    return pd.DataFrame(flags)


def find_unusual_reversal_rate(df: pd.DataFrame, min_txns: int = 20, threshold: float = 0.05) -> pd.DataFrame:
    """Flags merchants whose reversal rate is unusually high -- could mean
    a terminal/integration issue, or transactions being voided after the fact
    for suspicious reasons."""
    flags = []
    for merchant_id, group in df.groupby("merchant_id"):
        if len(group) < min_txns:
            continue
        rate = group["is_reversed"].mean()
        if rate > threshold:
            flags.append({
                "transaction_id": None,
                "merchant_id": merchant_id,
                "reason_code": "HIGH_REVERSAL_RATE",
                "detail": f"{rate:.1%} of {len(group)} transactions were reversed (threshold {threshold:.0%})",
                "confidence": min(0.95, 0.5 + rate),
            })
    return pd.DataFrame(flags)


def find_terminal_decline_spikes(df: pd.DataFrame, min_txns: int = 15, decline_rate_threshold: float = 0.4) -> pd.DataFrame:
    """Flags individual terminals with an unusually high decline rate --
    could indicate a misconfigured terminal, card skimming attempts, or a
    connectivity issue causing spurious declines."""
    flags = []
    approved_statuses = {"Approved"}
    for terminal_id, group in df.groupby("terminal_id"):
        if len(group) < min_txns or pd.isna(terminal_id) or terminal_id == "nan":
            continue
        decline_rate = (~group["status"].isin(approved_statuses)).mean()
        if decline_rate > decline_rate_threshold:
            flags.append({
                "transaction_id": None,
                "merchant_id": group["merchant_id"].iloc[0],
                "reason_code": "TERMINAL_DECLINE_SPIKE",
                "detail": f"Terminal {terminal_id} has a {decline_rate:.1%} decline rate over {len(group)} transactions",
                "confidence": min(0.95, 0.4 + decline_rate),
            })
    return pd.DataFrame(flags)


def find_cross_merchant_card_velocity(df: pd.DataFrame, window_minutes: int = 30,
                                       max_merchants: int = 3, max_txns: int = 5) -> pd.DataFrame:
    """The high-value fraud signal for card-present switch data: the SAME
    card (masked PAN) used at multiple different merchants/terminals in a
    short window. Legitimate customers rarely do this; stolen/cloned cards
    being tested or drained often do. This is deliberately per-card-across-
    all-merchants, unlike the generic per-merchant velocity check, because
    at this data's granularity almost no card repeats at a single merchant
    (see README for why the generic check doesn't fit this source).

    Implemented as a manual sliding window per card (not pandas .rolling())
    -- with tens of thousands of unique cards, rolling().apply() per-group
    overhead is too slow; a plain two-pointer scan over each card's small
    transaction list is dramatically faster.
    """
    flags = []
    known = df[df["customer_id"].notna()][
        ["transaction_id", "merchant_id", "customer_id", "timestamp"]
    ].sort_values("timestamp")

    # Skip one-off cards up front -- they can't breach a velocity check.
    repeat_cards = known["customer_id"].value_counts()
    repeat_cards = repeat_cards[repeat_cards > 1].index
    known = known[known["customer_id"].isin(repeat_cards)]

    window = np.timedelta64(window_minutes, "m")

    for card, group in known.groupby("customer_id", sort=False):
        ts = group["timestamp"].to_numpy()
        merchants = group["merchant_id"].to_numpy()
        txn_ids = group["transaction_id"].to_numpy()
        n = len(ts)

        left = 0
        for right in range(n):
            while ts[right] - ts[left] > window:
                left += 1
            count = right - left + 1
            uniq_merchants = len(set(merchants[left:right + 1]))
            if count > max_txns or uniq_merchants > max_merchants:
                flags.append({
                    "transaction_id": txn_ids[right],
                    "merchant_id": merchants[right],
                    "reason_code": "CROSS_MERCHANT_CARD_VELOCITY",
                    "detail": f"Card {card} used at {uniq_merchants} merchants / {count} txns within {window_minutes}min",
                    "confidence": 0.9,
                })
                break  # one flag per card is enough signal; move to the next card

    return pd.DataFrame(flags)
