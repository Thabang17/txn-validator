"""Pipeline flow for the EasyPay switch-export format. Distinct from
pipeline_flow.py (per-merchant flat CSVs) because this source's rows are
raw ISO8583 messages, not one-row-per-transaction -- it needs the collapse
step before anything else can run.

Run manually: python -m src.flows.easypay_flow <path_to_csv>
"""
import os
import sys

import pandas as pd
from prefect import flow, task, get_run_logger

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.easypay.collapser import collapse_to_transactions
from src.easypay import detection as ep_detection
from src.detection import rules, statistical
from src.db.models import get_session, Transaction, FlaggedTransaction


@task
def collapse(raw_path: str) -> pd.DataFrame:
    logger = get_run_logger()
    df = collapse_to_transactions(raw_path)
    dropped = df.attrs.get("unattributed_dropped", 0)
    logger.info(f"Collapsed to {len(df)} logical transactions "
                f"({dropped} unattributed rows dropped, {df['merchant_id'].nunique()} merchants)")
    return df


@task
def load_to_db(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    session = get_session()

    inserted_ids = []
    for _, row in df.iterrows():
        existing = session.query(Transaction).filter_by(
            merchant_id=row["merchant_id"], transaction_id=row["transaction_id"]
        ).first()
        if existing:
            inserted_ids.append(existing.id)
            continue
        txn = Transaction(
            transaction_id=row["transaction_id"],
            merchant_id=row["merchant_id"],
            timestamp=row["timestamp"],
            amount=row["amount"],
            currency=row.get("currency"),
            customer_id=row.get("customer_id"),
            payment_method=row.get("payment_method"),
            status=row.get("status"),
            source_file="easypay_export",
        )
        session.add(txn)
        session.flush()
        inserted_ids.append(txn.id)

    session.commit()
    session.close()

    df = df.copy()
    df["db_id"] = inserted_ids
    logger.info(f"Loaded {len(df)} transactions into DB")
    return df


@task
def run_all_detection(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()

    frames = {
        # generic checks (still meaningful here)
        "DATA_MISMATCH": rules.find_missing_or_invalid_fields(df),
        "ZSCORE_OUTLIER": statistical.zscore_outliers(df, threshold=3.5, min_history=30),
        "ML_ANOMALY": statistical.isolation_forest_outliers(df, contamination=0.02, min_history=30),
        # easypay-specific checks (fit this data's actual shape)
        "NO_RESPONSE": ep_detection.find_no_response(df),
        "HIGH_REVERSAL_RATE": ep_detection.find_unusual_reversal_rate(df),
        "TERMINAL_DECLINE_SPIKE": ep_detection.find_terminal_decline_spikes(df),
        "CROSS_MERCHANT_CARD_VELOCITY": ep_detection.find_cross_merchant_card_velocity(df),
    }

    for name, fdf in frames.items():
        logger.info(f"{name}: {len(fdf)} flag(s)")

    non_empty = [f for f in frames.values() if not f.empty]
    return pd.concat(non_empty, ignore_index=True) if non_empty else pd.DataFrame()


@task
def save_flags(flags: pd.DataFrame, txn_df: pd.DataFrame):
    if flags.empty:
        return
    logger = get_run_logger()
    session = get_session()

    id_lookup = dict(zip(
        zip(txn_df["merchant_id"], txn_df["transaction_id"]), txn_df["db_id"]
    ))

    saved = 0
    for _, flag in flags.iterrows():
        if flag["transaction_id"] is None:
            continue  # merchant/terminal-level flags aren't tied to one transaction
        fk = id_lookup.get((flag["merchant_id"], flag["transaction_id"]))
        if fk is None:
            continue
        existing = session.query(FlaggedTransaction).filter_by(
            transaction_fk=fk, reason_code=flag["reason_code"]
        ).first()
        if existing:
            continue
        session.add(FlaggedTransaction(
            transaction_fk=fk,
            merchant_id=flag["merchant_id"],
            reason_code=flag["reason_code"],
            detail=flag["detail"],
            confidence=flag["confidence"],
        ))
        saved += 1

    session.commit()
    session.close()
    logger.info(f"Saved {saved} new flag(s) to flagged_transactions")


@flow(name="easypay-validation-pipeline")
def run_easypay_pipeline(raw_path: str):
    df = collapse(raw_path)
    loaded_df = load_to_db(df)
    flags = run_all_detection(loaded_df)
    save_flags(flags, loaded_df)
    return flags


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "data/staging/easypay_sample.csv"
    run_easypay_pipeline(path)
