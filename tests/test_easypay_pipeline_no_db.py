"""Runs the full EasyPay detection stack against a real export, without
needing Postgres -- prints a summary so you can validate results before
wiring up the DB layer.
"""
import os
import sys
import time

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.easypay.collapser import collapse_to_transactions
from src.easypay import detection as ep_detection
from src.detection import rules, statistical


def main(raw_path: str):
    t0 = time.time()
    df = collapse_to_transactions(raw_path)
    print(f"Collapsed {os.path.basename(raw_path)} -> {len(df)} logical transactions "
          f"in {time.time()-t0:.1f}s ({df['merchant_id'].nunique()} merchants, "
          f"{df.attrs.get('unattributed_dropped', 0)} unattributed rows dropped)\n")

    checks = {
        "DATA_MISMATCH": lambda: rules.find_missing_or_invalid_fields(df),
        "ZSCORE_OUTLIER": lambda: statistical.zscore_outliers(df, threshold=3.5, min_history=30),
        "ML_ANOMALY": lambda: statistical.isolation_forest_outliers(df, contamination=0.02, min_history=30),
        "NO_RESPONSE": lambda: ep_detection.find_no_response(df),
        "HIGH_REVERSAL_RATE": lambda: ep_detection.find_unusual_reversal_rate(df),
        "TERMINAL_DECLINE_SPIKE": lambda: ep_detection.find_terminal_decline_spikes(df),
        "CROSS_MERCHANT_CARD_VELOCITY": lambda: ep_detection.find_cross_merchant_card_velocity(df),
    }

    print("=== Detection summary ===")
    all_flags = []
    for name, fn in checks.items():
        t0 = time.time()
        fdf = fn()
        print(f"{name:32s} {len(fdf):>6d} flag(s)  ({time.time()-t0:.1f}s)")
        if not fdf.empty:
            all_flags.append(fdf)

    combined = pd.concat(all_flags, ignore_index=True)
    combined.to_csv("data/processed/easypay_flags_summary.csv", index=False)
    print(f"\nTotal flags: {len(combined)} ({len(combined) / len(df):.1%} of transactions)")
    print(f"Wrote full flag list to data/processed/easypay_flags_summary.csv")

    print("\n=== Sample flags per category ===")
    for code in combined["reason_code"].unique():
        sample = combined[combined["reason_code"] == code].sample(min(2, (combined["reason_code"] == code).sum()), random_state=1)
        for _, row in sample.iterrows():
            print(f"  [{code}] {row['detail']}")


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "data/staging/easypay_sample.csv"
    main(path)
