"""Smoke test: runs fetch -> validate -> normalize -> detect end-to-end
using the mock data, without requiring a Postgres instance. Prints a
summary of what got flagged so you can eyeball that detection works.
"""
import os
import sys

import pandas as pd
import yaml

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.ingestion.fetcher import fetch_local
from src.ingestion.schema_validator import validate_file
from src.ingestion.normalizer import normalize
from src.detection import rules, statistical

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "merchants.yaml")


def main():
    with open(CONFIG_PATH) as f:
        config = yaml.safe_load(f)

    all_normalized = []

    for merchant_cfg in config["merchants"]:
        base = os.path.join(os.path.dirname(__file__), "..")
        pattern = os.path.join(base, merchant_cfg["source"]["path"])
        files = fetch_local(merchant_cfg["merchant_id"], pattern)

        for f in files:
            result = validate_file(f.path, merchant_cfg["column_map"])
            if not result.ok:
                print(f"[{merchant_cfg['merchant_id']}] QUARANTINED {f.path}: {result.error}")
                continue

            normalized = normalize(
                result.df, merchant_cfg["column_map"], merchant_cfg["merchant_id"],
                merchant_cfg["timestamp_format"], source_file=f.path,
            )
            dropped = normalized.attrs.get("dropped_rows", 0)
            print(f"[{merchant_cfg['merchant_id']}] validated + normalized {len(normalized)} rows "
                  f"({dropped} dropped during normalization)")
            all_normalized.append(normalized)

    df = pd.concat(all_normalized, ignore_index=True)
    print(f"\nTotal normalized transactions across all merchants: {len(df)}\n")

    det_cfg = config["detection"]
    flag_frames = {
        "DUPLICATE": rules.find_duplicates(df, det_cfg["duplicate_window_minutes"]),
        "DATA_MISMATCH": rules.find_missing_or_invalid_fields(df),
        "VELOCITY": rules.find_velocity_breaches(
            df, det_cfg["velocity"]["window_minutes"],
            det_cfg["velocity"]["max_txn_count_per_customer"],
            det_cfg["velocity"]["max_total_amount_per_customer"],
        ),
        "ZSCORE_OUTLIER": statistical.zscore_outliers(
            df, det_cfg["outlier"]["zscore_threshold"], det_cfg["outlier"]["min_history_for_stats"],
        ),
        "ML_ANOMALY": statistical.isolation_forest_outliers(
            df, det_cfg["isolation_forest"]["contamination"], det_cfg["outlier"]["min_history_for_stats"],
        ),
    }

    print("=== Detection summary ===")
    for name, fdf in flag_frames.items():
        print(f"{name}: {len(fdf)} flag(s)")

    print("\n=== Sample flags ===")
    all_flags = pd.concat([f for f in flag_frames.values() if not f.empty], ignore_index=True)
    with pd.option_context("display.max_colwidth", 80):
        print(all_flags.sample(min(10, len(all_flags)), random_state=1).to_string(index=False))


if __name__ == "__main__":
    main()
