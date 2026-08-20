"""EasyPay-format ingestion: this source exports raw ISO8583-style switch
messages, NOT one row per transaction. A single logical transaction spans
multiple rows as it moves through the message flow:

    Auth flow:        1200/100/220/200 (request)  -> 1210/210/110/230 (response)
    Reversal flow:     420/1420 (request)          -> 430/1430 (response)

Some requests never get a response at all (response code '-1', no Status) --
that's a real signal (timeout / system error), not something to discard.

This module collapses all of that into one row per UTI matching our
canonical transaction schema, so it can flow through the same normalizer/
detection engine as any other merchant source.
"""
import pandas as pd

REQUEST_TYPES = {1200, 100, 220, 200}
RESPONSE_TYPES = {1210, 210, 110, 230}
REVERSAL_REQUEST_TYPES = {420, 1420}
REVERSAL_RESPONSE_TYPES = {430, 1430}

# Priority for picking the "best" response row when a UTI has more than one
# (e.g. both a network-level 210 and issuer-level 1210 response).
RESPONSE_PRIORITY = {1210: 4, 230: 3, 210: 2, 110: 1}

CURRENCY_ISO_MAP = {
    "710": "ZAR", 710: "ZAR",
    "840": "USD", 840: "USD",
    "978": "EUR", 978: "EUR",
    "826": "GBP", 826: "GBP",
}


def _clean_terminal_id(series: pd.Series) -> pd.Series:
    return series.astype(str).str.strip()


def _parse_terminal_datetime(series: pd.Series) -> pd.Series:
    # Format: YYYYMMDDHHMMSS as an int/str, e.g. 20260801215957
    return pd.to_datetime(series.astype("Int64").astype(str), format="%Y%m%d%H%M%S", errors="coerce")


def collapse_to_transactions(raw_path: str) -> pd.DataFrame:
    df = pd.read_csv(raw_path, low_memory=False)
    df["Terminal ID"] = _clean_terminal_id(df["Terminal ID"])
    df["_ts"] = _parse_terminal_datetime(df["Terminal Date Time"])

    # --- requests: one representative row per UTI ---
    req = df[df["Message Type"].isin(REQUEST_TYPES)].copy()
    req = req.sort_values("_ts").drop_duplicates(subset="UTI", keep="first")
    req = req[[
        "UTI", "Retrieval Reference Number", "Card Acceptor ID", "Terminal ID",
        "Card Details", "Card Present", "transaction_amount", "Currency Code", "_ts",
    ]].rename(columns={
        "Retrieval Reference Number": "rrn",
        "Card Acceptor ID": "merchant_id",
        "Terminal ID": "terminal_id",
        "Card Details": "card_masked",
        "Card Present": "card_present",
        "transaction_amount": "requested_amount",
        "Currency Code": "currency_code",
        "_ts": "requested_at",
    })

    # --- responses: pick highest-priority response row per UTI ---
    resp = df[df["Message Type"].isin(RESPONSE_TYPES)].copy()
    resp["_prio"] = resp["Message Type"].map(RESPONSE_PRIORITY).fillna(0)
    resp = resp.sort_values("_prio", ascending=False).drop_duplicates(subset="UTI", keep="first")
    resp = resp[["UTI", "Status", "Response Code", "transaction_amount", "_ts"]].rename(columns={
        "Status": "status",
        "Response Code": "response_code",
        "transaction_amount": "response_amount",
        "_ts": "responded_at",
    })

    # --- reversal flag: any reversal-flow message present for this UTI ---
    reversal_mask = df["Message Type"].isin(REVERSAL_REQUEST_TYPES | REVERSAL_RESPONSE_TYPES)
    reversed_utis = set(df.loc[reversal_mask, "UTI"].unique())

    # --- merge ---
    merged = req.merge(resp, on="UTI", how="outer")
    merged["merchant_id"] = merged["merchant_id"].fillna(
        df.drop_duplicates("UTI").set_index("UTI")["Card Acceptor ID"]
    )
    merged["is_reversed"] = merged["UTI"].isin(reversed_utis)

    merged["amount"] = merged["requested_amount"].combine_first(merged["response_amount"]).abs()
    merged["timestamp"] = merged["requested_at"].combine_first(merged["responded_at"])

    merged["currency"] = merged["currency_code"].map(CURRENCY_ISO_MAP).fillna(merged["currency_code"].astype(str))

    def resolve_status(row):
        if pd.isna(row.get("status")):
            return "No Response" if pd.isna(row.get("responded_at")) else "Unknown"
        if row["is_reversed"]:
            return f"Reversed ({row['status']})"
        return row["status"]

    merged["status"] = merged.apply(resolve_status, axis=1)

    out = pd.DataFrame({
        "transaction_id": merged["UTI"],
        "merchant_id": merged["merchant_id"].astype(str),
        "timestamp": merged["timestamp"],
        "amount": merged["amount"],
        "currency": merged["currency"],
        "customer_id": merged["card_masked"],   # no true customer_id in this source; masked PAN is the closest stable identifier
        "payment_method": merged["card_present"].map({"Yes": "card_present", "No": "card_not_present"}),
        "status": merged["status"],
        "response_code": merged["response_code"],
        "terminal_id": merged["terminal_id"],
        "is_reversed": merged["is_reversed"],
        "has_response": merged["responded_at"].notna(),
    })

    out = out.dropna(subset=["transaction_id", "timestamp", "amount"])

    # A handful of response-only rows have no matching request and therefore
    # no merchant attribution -- can't be grouped/detected per-merchant, so
    # drop them but don't do it silently.
    unattributed = out["merchant_id"].isna() | (out["merchant_id"] == "nan")
    if unattributed.any():
        out.attrs["unattributed_dropped"] = int(unattributed.sum())
        out = out[~unattributed]
    else:
        out.attrs["unattributed_dropped"] = 0

    return out
