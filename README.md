# Daily PnL Pipeline — CIBC Take-Home Assignment

A three-stage Databricks medallion pipeline that ingests daily market prices and mock client trades, validates and conforms them through bronze → silver → gold layers, and produces end-of-day positions and PnL proxies.

---

## Architecture

```
Yahoo Finance API          Mock trade generator
       │                          │
       ▼                          ▼
┌─────────────────────────────────────────┐
│  01_bronze_ingest.py                    │  Bronze layer
│  MERGE into:                            │
│    bronze.market_prices (ticker+date)   │
│    bronze.trades        (trade_id)      │
└───────────────┬─────────────────────────┘
                │
                ▼
┌─────────────────────────────────────────┐
│  02_silver_conform.py                   │  Silver layer
│  DQ rules → clean rows MERGE to:        │
│    silver.market_prices                 │
│    silver.trades (after de-dup)         │
│  Rejects → silver.dq_quarantine         │
└───────────────┬─────────────────────────┘
                │
                ▼
┌─────────────────────────────────────────┐
│  03_gold_pnl.py                         │  Gold layer
│  MERGE into:                            │
│    gold.daily_pnl   (client+ticker+date)│
│    gold.positions   (client+ticker+date)│
└─────────────────────────────────────────┘
                │
                ▼
┌─────────────────────────────────────────┐
│  audit.run_metrics                      │  Observability
│  One row per stage per run_date         │
└─────────────────────────────────────────┘
```

All tables live in the `daily_pnl` Unity Catalog. All stages use `MERGE INTO` on their natural keys — the pipeline is fully idempotent.

---

## Running the Pipeline

### Parameters

Every notebook exposes two widget parameters:

| Widget | Type | Default | Description |
|--------|------|---------|-------------|
| `start_date` | String (`YYYY-MM-DD`) | blank → `date.today()` | First date to process (inclusive). |
| `end_date` | String (`YYYY-MM-DD`) | blank → `date.today()` | Last date to process (inclusive). Must be ≥ `start_date`. |

Both defaulting to blank gives a single-day run for today, the standard daily-job case. Supply a range for backfill or restatement.


## Logging & Metrics

Each notebook appends a structured row to `daily_pnl.audit.run_metrics` at the end of its run. Re-running for the same date overwrites the existing row (`replaceWhere` on the partition).

| Column | Description |
|--------|-------------|
| `pipeline_stage` | `bronze` / `silver` / `gold` |
| `run_date` | Logical processing date |
| `rows_in` | Rows entering this stage |
| `rows_out` | Rows written to the target table(s) |
| `rows_rejected` | Rows sent to `dq_quarantine` (silver only) |
| `rows_deduped` | Duplicate rows removed (silver only) |
| `extra_metrics` | JSON blob — stage-specific counters (ticker counts, PnL totals, etc.) |
| `status` | `success` or `failure` |
| `logged_at` | UTC write timestamp |

Key monitoring queries are in `04_daily_job.py` Section 4, including a 7-day health view, reject-rate trend, and failure alert.

---

## Assumptions

1. **Yahoo Finance as market data proxy.** `yfinance` is used for convenience; it covers the 10 tickers in the assignment. In a production system this would be a Bloomberg BLPAPI or Refinitiv tick feed.

2. **Deterministic mock trades.** Trade records are seeded by `MD5(run_date)` so the same date always generates identical trades. This makes bronze re-runs idempotent without needing a real FIX feed. A real system would ingest from a message broker (Kafka, MQ) with at-least-once delivery and deduplicate on `trade_id` in silver.

3. **PnL is a proxy, not full P&L.** The formula `signed_qty × (close_price − trade_price)` measures how far the execution price diverged from that day's close. It does not account for prior day's positions, commissions, FX, or corporate actions. 

---

## Tradeoffs

### MERGE vs. INSERT OVERWRITE

All stages use `MERGE INTO` on natural keys rather than `INSERT OVERWRITE` the whole partition. This is safer for multi-writer scenarios and handles row-level restatements (e.g., a price correction for one ticker should not touch other tickers in the same partition). The tradeoff is higher Spark planning cost — for small volumes (10 tickers, 80 trades) this is negligible, but at millions of rows per partition `INSERT OVERWRITE` would be faster.


### Driver-side ticker collect for referential check
Valid tickers for the referential integrity rule are collected to the driver (`set` of 10 strings) and used in `isin()`. This is correct and fast for a small, bounded ticker universe. If the universe grew to thousands of symbols, this should be replaced with a broadcast join to avoid driver memory pressure and repeated Spark actions.


### Nearest-prior-date price join (non-equi left join + window)

Joining trades to prices on `price_date ≤ trade_date` then windowing to select the nearest row is correct and handles gaps robustly. It generates a cross-product before the window filter, which is expensive at scale. 

---

## What I'd Add in Production

### Data quality & observability
- **Data lineage** via Unity Catalog's built-in column-level lineage view.

### Infrastructure
- **Databricks Secrets** (or Azure Key Vault) for any API credentials; no plaintext config in notebooks.
- **Unity Catalog row-level security** — clients should only see their own positions.
- **Photon-enabled clusters** for the silver and gold stages to accelerate DataFrame operations.

### Pipeline architecture
- **Streaming bronze ingest** via Databricks Auto Loader (`cloudFiles`) reading from a landing zone (ADLS/S3) rather than calling Yahoo Finance inline. The pipeline would then be triggered by file arrival rather than a time-based cron.


### Market data
- Replace `yfinance` with a licensed feed (Bloomberg BLPAPI, Refinitiv, ICE Data Services) with proper SLA, historical correction delivery, and corporate actions adjustments.
- Store raw API responses in a separate **raw/landing** layer before bronze so the original payload is preserved and replayable.

### Trade feed
- Replace mock generation with a real trade feed integration — Kafka topic from an OMS, FIX drop-copy, or settlement file from the clearing broker.

