"""Main pipeline flow. Run manually with `python -m src.flows.pipeline_flow`,
or deploy with a Prefect schedule for periodic batch pulls (see README for
suggested cron, e.g. every 30-60 min since this doesn't need to be real-time).
"""
import os
import sys

import pandas as pd
import yaml
from prefect import flow, task, get_run_logger

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.ingestion.fetcher import fetch_local, move_to_processed, move_to_quarantine
from src.ingestion.schema_validator import validate_file
from src.ingestion.normalizer import normalize
from src.detection import rules, statistical
from src.db.models import get_session, Transaction, FlaggedTransaction, QuarantinedFile

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "..", "config", "merchants.yaml")


def load_config() -> dict:
    with open(CONFIG_PATH) as f:
        return yaml.safe_load(f)


@task
def fetch_merchant_files(merchant_cfg: dict) -> list:
    logger = get_run_logger()
    base = os.path.join(os.path.dirname(__file__), "..", "..")
    pattern = os.path.join(base, merchant_cfg["source"]["path"])
    files = fetch_local(merchant_cfg["merchant_id"], pattern)
    logger.info(f"[{merchant_cfg['merchant_id']}] found {len(files)} file(s) to process")
    return files


@task
def validate_and_normalize(fetched_file, merchant_cfg: dict) -> pd.DataFrame | None:
    logger = get_run_logger()
    result = validate_file(fetched_file.path, merchant_cfg["column_map"])

    base = os.path.join(os.path.dirname(__file__), "..", "..")
    quarantine_dir = os.path.join(base, "data", "quarantine")
    processed_dir = os.path.join(base, "data", "processed")

    if not result.ok:
        logger.warning(f"[{merchant_cfg['merchant_id']}] quarantining {fetched_file.path}: {result.error}")
        dest = move_to_quarantine(fetched_file.path, quarantine_dir)
        session = get_session()
        session.add(QuarantinedFile(
            merchant_id=merchant_cfg["merchant_id"],
            file_path=dest,
            error_detail=result.error,
        ))
        session.commit()
        session.close()
        return None

    normalized = normalize(
        result.df, merchant_cfg["column_map"], merchant_cfg["merchant_id"],
        merchant_cfg["timestamp_format"], source_file=fetched_file.path,
    )
    dropped = normalized.attrs.get("dropped_rows", 0)
    if dropped:
        logger.warning(f"[{merchant_cfg['merchant_id']}] dropped {dropped} unparseable rows during normalization")

    move_to_processed(fetched_file.path, processed_dir)
    return normalized


@task
def load_to_db(df: pd.DataFrame) -> pd.DataFrame:
    """Loads normalized rows into Postgres, returns df with DB ids attached
    (needed so detection results can reference transactions.id as FK)."""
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
            source_file=row["source_file"],
        )
        session.add(txn)
        session.flush()  # get txn.id without full commit
        inserted_ids.append(txn.id)

    session.commit()
    session.close()

    df = df.copy()
    df["db_id"] = inserted_ids
    logger.info(f"Loaded {len(df)} transactions into DB")
    return df


@task
def run_detection(df: pd.DataFrame, detection_cfg: dict) -> pd.DataFrame:
    logger = get_run_logger()
    all_flags = [
        rules.find_duplicates(df, detection_cfg["duplicate_window_minutes"]),
        rules.find_missing_or_invalid_fields(df),
        rules.find_velocity_breaches(
            df,
            detection_cfg["velocity"]["window_minutes"],
            detection_cfg["velocity"]["max_txn_count_per_customer"],
            detection_cfg["velocity"]["max_total_amount_per_customer"],
        ),
        statistical.zscore_outliers(
            df,
            detection_cfg["outlier"]["zscore_threshold"],
            detection_cfg["outlier"]["min_history_for_stats"],
        ),
        statistical.isolation_forest_outliers(
            df,
            detection_cfg["isolation_forest"]["contamination"],
            detection_cfg["outlier"]["min_history_for_stats"],
        ),
    ]
    flags = pd.concat([f for f in all_flags if not f.empty], ignore_index=True) if any(
        not f.empty for f in all_flags) else pd.DataFrame()

    logger.info(f"Detection produced {len(flags)} flag(s)")
    return flags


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


@flow(name="transaction-validation-pipeline")
def run_pipeline():
    logger = get_run_logger()
    config = load_config()

    for merchant_cfg in config["merchants"]:
        files = fetch_merchant_files(merchant_cfg)
        normalized_frames = []
        for f in files:
            normalized = validate_and_normalize(f, merchant_cfg)
            if normalized is not None and not normalized.empty:
                normalized_frames.append(normalized)

        if not normalized_frames:
            logger.info(f"[{merchant_cfg['merchant_id']}] nothing new to process")
            continue

        merchant_df = pd.concat(normalized_frames, ignore_index=True)
        loaded_df = load_to_db(merchant_df)
        flags = run_detection(loaded_df, config["detection"])
        save_flags(flags, loaded_df)


if __name__ == "__main__":
    run_pipeline()
