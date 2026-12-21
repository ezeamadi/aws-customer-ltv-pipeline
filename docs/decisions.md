# Decisions log

Every rule traces back to a profiling result or a measured outcome, not an assumption.

## Source-data findings (profiling)

| # | Finding | Decision |
|---|---|---|
| 1 | `ITEM_PRICE` doubles with quantity | `ITEM_PRICE` is the **line total**; never multiply by quantity |
| 2 | Paid options raise the line price by exactly the option total | Options are already inside `ITEM_PRICE`; never add `OPTION_PRICE` to revenue |
| 3 | `BOTTLE DEPOSIT` options ($0.05) are inside `ITEM_PRICE` | Deposits are not sales: `line_revenue = ITEM_PRICE − deposit_amount` |
| 4 | No negative option prices | Discount-effectiveness metric **cannot be built**; reported to the requirement owner |
| 5 | `OPTION_QUANTITY` is always 1 | Kept, never used as a multiplier |
| 6 | 616 duplicate option groups, all exact copies, all $0 | Deduplicate; revenue impact verified at $0.00 |
| 7 | 1 NULL `LINEITEM_ID` | Quarantine |
| 8 | 8.75% of lines have NULL `USER_ID` | Excluded from customer metrics, included in sales metrics (9.25% of revenue) |
| 9 | Order-level attributes never differ across lines of an order | Safe to build `silver.orders` (checked again in the job; it fails on any conflict) |
| 10 | 827 rows from a development app or "Test Items" category | Excluded in Silver, kept in Bronze, count logged |
| 11 | Categories contain URLs, typos, duplicates | Strip URLs, then map raw → clean through a version-controlled mapping file |
| 12 | Source `date_dim` covers 2023 only | Calendar generated in PySpark with rule-based US federal holidays |
| 13 | Breakfast items ordered at 11:00–13:00 UTC | Business date and hour derived in `America/New_York` |
| 14 | `USER_ID` / `RESTAURANT_ID` are MongoDB ObjectIds | Signup and onboarding dates decoded from the first 8 hex characters |
| 15 | Data ends 2024-02-20 | "Today" for recency and churn is the **run date**, never the wall clock |

## Build decisions

| Decision | Reason / evidence |
|---|---|
| Diff-then-MERGE on a business-column hash (never `loaded_at`) | A MERGE touching one month rewrote 3,692 unchanged rows; after the diff, reruns skip the MERGE entirely |
| `localCheckpoint()` before MERGE | Iceberg MERGE planning failed when a Python UDF and window functions were in the lineage |
| Delete-then-append for quarantine | A Glue retry had appended duplicate quarantine rows |
| Soft deletes: key diff + circuit breaker (1%) + snapshot-time guard | Tested with simulated deletes (3 deleted and restored; 5,000 blocked) |
| 90-day window replace, aligned to whole months | Iceberg overwrite-by-filter requires whole files; covers late data, corrections and deletes |
| Point-in-time snapshot with as-of loyalty and business flags | Today's Type-1 values would leak the future into history and into the backtest |
| `percent_rank` instead of `ntile` for tiers and RFM | Ties get the same score; deterministic across runs |
| VIP requires `churn_status = Active` | 32% of "VIPs" (674 of 2,084) were not active |
| CLV model: status × tenure factors, 3-month floor, calibrated on a past year | Backtest: v1 bias +135% → −5.9%; worst tenure bias 573% → 44% |
| Production model refit on the newest complete year, individuals only | The 2022 calibration year had almost no customers with 12+ months of tenure |
| Business-account flag (≥ 4 orders per purchase day or ≥ 3 stores in one day) | 145 accounts, 13.1% of customer revenue, ~21× an individual's spend |
| Shared library `resolve_args` for workflow run properties | One `RUN_DATE` per run; jobs still run standalone with their own parameters |
| Generated calendar keeps the federal "observed" rule | 1 mismatch with the source calendar (2023-11-10, Veterans Day observed), documented |

## Business rules

| Area | Rule |
|---|---|
| Revenue | `line_revenue = ITEM_PRICE − deposit_amount`; all revenue is a sum of `line_revenue` |
| Customer | Non-null `USER_ID`; suspected business accounts excluded from customer-level modeling |
| Loyalty member | At least one loyalty order, as of the snapshot date |
| Churn status | Active ≤ 45 days since last order · At risk 46–90 · Churned > 90 |
| RFM | Scored among customers with an order in the last 12 months; segment precedence: Business → New → Lapsed → VIP (Active only) → Churn risk → Regular |
| Partial months | April 2020 and February 2024 flagged `is_partial_month` |
| Deletes | Never hard-deleted; `is_deleted = true`, Gold excludes deleted rows |
