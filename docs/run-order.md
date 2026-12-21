# Run order and job parameters

All jobs use the shared library (`--extra-py-files s3://<ARTIFACTS_BUCKET>/libs/ltv_common.py`) and `--datalake-formats iceberg`.

## Daily workflow: `ltv-daily-pipeline`

**Run properties** (set once per run, read by every job through `lc.resolve_args`):

| Key | Value |
|---|---|
| `RUN_DATE` | `auto` in production (resolved to yesterday by the first job); an explicit date for replays |
| `LOOKBACK_DAYS` | `90` |
| `BIZ_ORDERS_PER_DAY` | `4` |
| `BIZ_STORES_PER_DAY` | `3` |
| `MODEL_VERSION` | `v1_tenure_floor3_indiv` |
| `PARAM_CALIBRATION_MONTH` | `2023-02-01` |

**Max concurrency:** 1. All event triggers watch `SUCCEEDED`, so nothing downstream starts after a failure.

| # | Job | Role / network | Key job parameters | Trigger |
|---|---|---|---|---|
| 1 | `ltv-extract-bronze` | Ingest role, Glue JDBC connection (VPC) | `MODE=incremental`, `LOOKBACK_HOURS=2`, `DB_HOST`, `DB_SECRET_ARN`, `BRONZE_BUCKET` | Start (on demand / schedule) |
| 2 | `ltv-silver-order-lines` | Transform role | `LOAD_DATE` (from `RUN_DATE`), `BRONZE_BUCKET`, `SALT_PARAM` | After 1 |
| 3 | `ltv-silver-order-line-options` | Transform role | `LOAD_DATE`, `BRONZE_BUCKET` | After 2 |
| 4 | `ltv-silver-deletes` | Transform role | `LOAD_DATE`, `MAX_DELETE_PCT=1`, `TEST_DROP_KEYS=0` | After 3 |
| 5 | `ltv-silver-orders` | Transform role | none | After 4 |
| 6a | `ltv-silver-dims` | Transform role | `BIZ_*` | After 5 (parallel with 6b) |
| 6b | `ltv-gold-customer-daily` | Transform role | `RUN_DATE`, `LOOKBACK_DAYS` | After 5 (parallel with 6a) |
| 7 | `ltv-gold-customer-snapshot` | Transform role | `RUN_DATE`, `MODE=daily`, `MODEL_VERSION`, `PARAM_CALIBRATION_MONTH`, `BIZ_*` | After **ALL** of 6a and 6b |
| 8 | `ltv-gold-marts` | Transform role | `RUN_DATE`, `LOOKBACK_DAYS` | After 7 |

## Outside the daily run

| Job | When | Parameters |
|---|---|---|
| `ltv-load-source-csv` | Once: loads the source CSVs into SQL Server | `DB_HOST`, `DB_SECRET_ARN`, `LANDING_PATH` |
| `ltv-extract-bronze` | Initial full load | `MODE=full` |
| `ltv-silver-dim-date` | When the calendar range changes | `START_DATE`, `END_DATE` |
| `ltv-silver-category-profile` / `ltv-silver-ref-category-map` | When new raw categories appear | `MAP_PATH` |
| `ltv-gold-customer-daily` | Monthly full rebuild | `LOOKBACK_DAYS=3650` |
| `ltv-gold-customer-snapshot` | Backfill or after a model change | `MODE=backfill` |
| `ltv-gold-clv-backtest` | Yearly recalibration | `MODE=backtest` or `calibrate_only`, `CALIBRATION_MONTH`, `CUTOFF_MONTH`, `MIN_CELL=100`, `POPULATION=individuals` |
| `ltv-iceberg-maintenance` | Weekly, outside the nightly window | `RETAIN_DAYS=7`, `RETAIN_LAST=5`, `ORPHAN_DAYS=3`, `ORPHAN_DRY_RUN` |

## Recalibrating the CLV model

1. `ltv-gold-clv-backtest` with `MODE=calibrate_only`, `CALIBRATION_MONTH=<latest month with 12 months of outcomes>`, `POPULATION=individuals`
2. Set the workflow run property `PARAM_CALIBRATION_MONTH` to that month
3. `ltv-gold-customer-snapshot` with `MODE=backfill`, then `ltv-gold-marts` with `LOOKBACK_DAYS=3650`
