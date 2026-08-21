"""Catches anomalies the deterministic rules miss -- amounts that are
statistically unusual for a given merchant, or multivariate patterns
(amount + timing + method combos) that don't fit the normal shape.
"""
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest


def zscore_outliers(df: pd.DataFrame, threshold: float, min_history: int) -> pd.DataFrame:
    flags = []
    for merchant_id, group in df.groupby("merchant_id"):
        if len(group) < min_history:
            continue  # not enough history to trust a z-score yet

        mean = group["amount"].mean()
        std = group["amount"].std()
        if std == 0 or np.isnan(std):
            continue

        z = (group["amount"] - mean) / std
        outliers = group[z.abs() > threshold]
        for _, row in outliers.iterrows():
            flags.append({
                "transaction_id": row["transaction_id"],
                "merchant_id": merchant_id,
                "reason_code": "ZSCORE_OUTLIER",
                "detail": f"Amount {row['amount']} is {z.loc[row.name]:.1f} std devs from merchant mean ({mean:.2f})",
                "confidence": min(0.99, 0.5 + abs(z.loc[row.name]) / (threshold * 4)),
            })
    return pd.DataFrame(flags)


def isolation_forest_outliers(df: pd.DataFrame, contamination: float, min_history: int = 30) -> pd.DataFrame:
    flags = []
    for merchant_id, group in df.groupby("merchant_id"):
        if len(group) < min_history:
            continue

        features = group.copy()
        features["hour"] = features["timestamp"].dt.hour
        features["dow"] = features["timestamp"].dt.dayofweek
        X = features[["amount", "hour", "dow"]].fillna(0)

        model = IsolationForest(contamination=contamination, random_state=42)
        preds = model.fit_predict(X)
        scores = model.decision_function(X)

        anomaly_mask = preds == -1
        for idx, is_anomaly in zip(features.index, anomaly_mask):
            if is_anomaly:
                row = features.loc[idx]
                score = scores[features.index.get_loc(idx)]
                # decision_function: more negative = more anomalous. Normalize to 0-1ish confidence.
                confidence = min(0.99, max(0.5, 0.5 - score))
                flags.append({
                    "transaction_id": row["transaction_id"],
                    "merchant_id": merchant_id,
                    "reason_code": "ML_ANOMALY",
                    "detail": f"Isolation Forest flagged unusual amount/timing combination (score={score:.3f})",
                    "confidence": confidence,
                })
    return pd.DataFrame(flags)
