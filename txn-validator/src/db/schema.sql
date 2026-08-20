-- Canonical transactions table. Populated by the normalizer after each
-- merchant's raw CSV is validated and mapped to this shape.
CREATE TABLE IF NOT EXISTS transactions (
    id              BIGSERIAL PRIMARY KEY,
    transaction_id  TEXT NOT NULL,       -- original ID from merchant source
    merchant_id     TEXT NOT NULL,
    "timestamp"     TIMESTAMP NOT NULL,
    amount          NUMERIC(14, 2) NOT NULL,
    currency        TEXT NOT NULL,
    customer_id     TEXT,
    payment_method  TEXT,
    status          TEXT,
    source_file     TEXT NOT NULL,       -- which CSV this row came from (audit trail)
    ingested_at     TIMESTAMP NOT NULL DEFAULT now(),
    UNIQUE (merchant_id, transaction_id)  -- idempotency: re-ingesting a file won't duplicate rows
);

CREATE INDEX IF NOT EXISTS idx_transactions_merchant_time
    ON transactions (merchant_id, "timestamp");

CREATE INDEX IF NOT EXISTS idx_transactions_customer
    ON transactions (merchant_id, customer_id);

-- Flags raised by the detection engine. Never mutates the transactions
-- table -- flags live alongside it and reference it.
CREATE TABLE IF NOT EXISTS flagged_transactions (
    id                  BIGSERIAL PRIMARY KEY,
    transaction_fk      BIGINT NOT NULL REFERENCES transactions (id),
    merchant_id         TEXT NOT NULL,
    reason_code         TEXT NOT NULL,     -- e.g. DUPLICATE, VELOCITY, ZSCORE_OUTLIER, SCHEMA_MISMATCH
    detail              TEXT,              -- human-readable explanation
    confidence          NUMERIC(4, 3) NOT NULL, -- 0.000 - 1.000
    detected_at         TIMESTAMP NOT NULL DEFAULT now(),
    review_status       TEXT NOT NULL DEFAULT 'pending', -- pending | confirmed | dismissed
    reviewed_by         TEXT,
    reviewed_at         TIMESTAMP,
    UNIQUE (transaction_fk, reason_code)
);

CREATE INDEX IF NOT EXISTS idx_flags_status
    ON flagged_transactions (review_status);

-- Quarantine log for files that failed schema validation entirely.
CREATE TABLE IF NOT EXISTS quarantined_files (
    id              BIGSERIAL PRIMARY KEY,
    merchant_id     TEXT NOT NULL,
    file_path       TEXT NOT NULL,
    error_detail    TEXT NOT NULL,
    quarantined_at  TIMESTAMP NOT NULL DEFAULT now()
);
