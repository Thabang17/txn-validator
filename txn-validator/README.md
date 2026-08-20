# Transaction Validator Pipeline

A batch pipeline that pulls merchant transaction data on a schedule,
validates and normalizes it into a canonical schema, loads it into
Postgres, and runs rule-based + statistical anomaly detection to flag
errors for human review.

Two source formats are supported out of the box:
- **Flat per-merchant CSVs** — one file per merchant, one row per transaction
- **EasyPay-style switch exports** — a single multi-merchant file where each
  transaction spans several raw ISO8583 message rows (see below)

## Project layout

```
config/                    Configuration (not code, not data)
  merchants.yaml              per-merchant schema mapping + detection thresholds

sample_data/                Demo/test fixtures — versioned, safe to commit
  generate_mock_csvs.py       generates realistic mock CSVs with injected errors
  generated/                  the generated demo CSVs live here

data/                        Runtime working directories — gitignored, empty at rest
  staging/                     inbox: files land here to be processed
  processed/                   successfully processed files get moved here
  quarantine/                  files that failed validation get moved here

src/
  ingestion/                  fetch -> validate -> normalize, for flat CSV sources
    fetcher.py                   pulls files (local impl included; SFTP/S3 stubbed)
    schema_validator.py          pandera-based validation, quarantines bad files
    normalizer.py                maps merchant-specific columns -> canonical schema
  detection/                  generic detection, works on any canonical-schema data
    rules.py                     duplicate / velocity / missing-field checks
    statistical.py               z-score + Isolation Forest anomaly detection
  easypay/                    EasyPay-specific ingestion + detection (see below)
    collapser.py                  collapses multi-row ISO8583 messages into transactions
    detection.py                  checks specific to card-switch data
  db/
    schema.sql                   Postgres DDL
    models.py                    SQLAlchemy models + session helper
  flows/                      Prefect flows tying each source's pipeline together
    pipeline_flow.py             flat per-merchant CSV pipeline
    easypay_flow.py              EasyPay switch-export pipeline

tests/                       No-DB smoke tests — run the real logic, print results
  test_pipeline_no_db.py
  test_easypay_pipeline_no_db.py

requirements.txt
.env.example
.gitignore
```

The three-way split is deliberate: **config** is settings you tune,
**sample_data** is fixtures you commit, **data** is the pipeline's own
scratch space that should never be committed (it's gitignored — see
`.gitignore`). Real transaction data should never end up in `sample_data`
or version control.

## Setup

1. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

2. **Set up Postgres**
   ```bash
   createdb txn_validator
   psql txn_validator -f src/db/schema.sql
   cp .env.example .env   # edit DATABASE_URL if needed
   ```

3. **Generate sample data and load it into the inbox** (so you can run
   this end-to-end without real merchant access yet)
   ```bash
   python sample_data/generate_mock_csvs.py     # writes to sample_data/generated/
   cp sample_data/generated/*.csv data/staging/  # simulate an incoming pull
   ```
   The generator creates 3 merchant CSVs, each with different column names/
   formats (matching `config/merchants.yaml`), and intentionally injects
   duplicates, missing fields, non-positive amounts, extreme outliers, and a
   velocity burst — so detection has real things to catch.

4. **Run the pipeline once**
   ```bash
   python -m src.flows.pipeline_flow
   ```

5. **Check results**
   ```sql
   select reason_code, count(*) from flagged_transactions group by 1;
   select * from flagged_transactions where review_status = 'pending' limit 20;
   ```

## Scheduling (batch, not real-time)

Deploy as a Prefect scheduled deployment rather than a long-running service:

```bash
prefect deployment build src/flows/pipeline_flow.py:run_pipeline \
    --name "merchant-pull" --cron "0 * * * *"   # hourly; adjust as needed
prefect deployment apply run_pipeline-deployment.yaml
prefect agent start
```

## Connecting real merchants (flat CSV sources)

1. **`config/merchants.yaml`** — add each real merchant's `column_map`
   (their raw CSV column names -> canonical names) and `source.path`.
2. **`src/ingestion/fetcher.py`** — implement `fetch_sftp` (or an S3/GCS
   equivalent) using real credentials. Everything downstream (validation,
   normalization, detection) is already source-agnostic.

## EasyPay switch-export format

`src/easypay/` handles raw ISO8583-style switch exports, which are
structurally different from the flat per-merchant CSVs above:

- **Multi-row transactions**: each logical transaction spans several rows
  as it moves through the message flow (auth request -> response ->
  optional reversal request/response). `collapser.py` collapses these into
  one row per transaction (keyed on `UTI`) before anything else runs.
- **No per-merchant files**: one export contains many merchants at once
  (`Card Acceptor ID` = merchant). Detection runs both per-merchant and
  file-wide.
- **No real customer_id**: the closest stable identifier is the masked PAN
  (`Card Details`, e.g. `528497******5914`), used as `customer_id`.
- **Orphaned requests**: some requests never get a response (timeouts) —
  flagged as `NO_RESPONSE` rather than silently dropped.

### EasyPay-specific detection (`src/easypay/detection.py`)

- `NO_RESPONSE` — requests with no matching response (system/network issue)
- `HIGH_REVERSAL_RATE` — merchants with an abnormal reversal rate
- `TERMINAL_DECLINE_SPIKE` — individual terminals with high decline rates
- `CROSS_MERCHANT_CARD_VELOCITY` — the same card used at multiple merchants/
  terminals in a short window. This replaces the generic per-merchant
  velocity check for this source, because at this data's granularity almost
  no card repeats at a single merchant — the real fraud signal here is
  cross-merchant, not per-merchant.

### Run it

```bash
python -m src.flows.easypay_flow /path/to/export.csv
# or, without touching Postgres, to sanity-check results first:
python tests/test_easypay_pipeline_no_db.py /path/to/export.csv
```

### Known performance issue — read before running on larger files

Tested against a real 750K-row / 241K-transaction export:

| Step | Time |
|---|---|
| Collapse (message rows -> transactions) | ~12s |
| DATA_MISMATCH, NO_RESPONSE, ZSCORE_OUTLIER, HIGH_REVERSAL_RATE, TERMINAL_DECLINE_SPIKE | a few seconds each |
| CROSS_MERCHANT_CARD_VELOCITY | ~8s |
| **ML_ANOMALY (Isolation Forest)** | **~137s** |

Isolation Forest fits a separate model per merchant (32K+ merchants in that
file), and that per-merchant model-fitting loop is the bottleneck. Options
before running this on a recurring schedule against bigger files:
1. Only run Isolation Forest for merchants above a minimum transaction
   volume (most of the 137s is spent on merchants with barely enough data
   for the model to be meaningful anyway)
2. Fit one model across all merchants with `merchant_id` as a categorical
   feature, instead of one model per merchant
3. Run it on a slower cadence (e.g. daily) than the other checks (hourly)

None of this is done yet — flagging it here rather than letting a
production schedule quietly become a multi-minute bottleneck.

## Extending detection

Generic detection lives in `src/detection/`; EasyPay-specific detection in
`src/easypay/detection.py`. Thresholds for the generic checks are in
`config/merchants.yaml` under `detection:` — tune these based on
false-positive rates once you start reviewing flags. EasyPay-specific
thresholds are currently function defaults in `src/easypay/detection.py`
(not yet pulled into config — worth doing once you've settled on values).

## Review / feedback loop (not built yet)

The schema already supports it: `flagged_transactions.review_status`
(`pending` / `confirmed` / `dismissed`) plus `reviewed_by` / `reviewed_at`.
A natural next step is a small FastAPI + frontend (or a scheduled export to
CSV/dashboard) that lets you or merchants mark flags, feeding back into
threshold tuning over time.
