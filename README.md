# Customer Lifetime Value Pipeline on AWS

An AWS-native daily batch pipeline that turns raw restaurant-ordering data from SQL Server into an Apache Iceberg lakehouse (Bronze → Silver → Gold) and models **customer lifetime value (CLV)**: historical value, a validated 12-month prediction, and how each customer's value changes month by month. Secondary outputs: RFM segmentation, churn indicators, sales trends, top locations, and loyalty-program impact.

All transformation logic is **PySpark on AWS Glue**. No external tools (no dbt, Snowflake, or Airflow). Everything was built through the AWS console and torn down after the project.

---

## Highlights

| Area                        | Result                                                                                                                                                                                                                                                                                                 |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Scale**                   | 203,519 source order lines · 20,059 customers · 27 restaurants · Apr 2020 – Feb 2024                                                                                                                                                                                                                   |
| **Reconciliation**          | Every layer reconciles to the cent: **$1,771,496.70** total revenue from Silver lines to every Gold table                                                                                                                                                                                              |
| **Idempotency**             | A full end-to-end workflow rerun for an already-processed date changed **nothing**: every MERGE skipped, every Gold total and prediction identical (9 jobs, 23 minutes)                                                                                                                                |
| **Incremental correctness** | The incremental extract was cross-checked against an independent full extract: **123 = 123** line IDs, 0 missing, 0 extra                                                                                                                                                                              |
| **CLV model**               | The first formula over-predicted next-year spend by **+135%** (worse than a naive baseline). A backtest-driven, tenure-aware model calibrated on a prior year cut overall bias to **−5.9%** and the worst tenure-group bias from **573%** to **44%**                                                   |
| **Data-quality discovery**  | **145 accounts (0.7%)** behaving like business/operations accounts held **13.1%** of customer revenue. They were flagged point-in-time and excluded from customer-level modeling                                                                                                                       |
| **Business finding**        | The loyalty program launched in **March 2023** (discovered from the data, not documented in the source). Members spend 2.3× more, but a before/after comparison against non-members estimates the program effect at **≈ +$32 per member per 90 days**, likely an upper bound because of self-selection |

---

## Architecture

![Architecture](architecture/architecture.png)

```
SQL Server (RDS, private subnet)
   │  Glue JDBC connection (VPC, interface endpoints: Secrets Manager, Logs, Glue, STS)
   ▼
Bronze  S3 · Parquet · partitioned by load_date · KMS (bronze key)
   │  incremental window extract (+2 h lookback) + full key snapshot for delete detection
   ▼
Silver  S3 · Apache Iceberg · Glue Data Catalog · KMS (curated key)
   │  clean, typed, deduplicated entities; diff-then-MERGE; soft deletes; quarantine
   ▼
Gold    S3 · Apache Iceberg · business tables (CLV, segments, sales, restaurants, loyalty)
   │
   ├─► Athena (SQL, time travel, investigations)
   └─► Quick Sight (dashboards via SPICE)

Orchestration: Glue Workflow (run properties, parallel branch, ALL-join)
Alerting:      EventBridge (Glue job FAILED/TIMEOUT) → SNS email
Operations:    Iceberg maintenance job · audit table (one row per job step)
```

### Tech stack

| Layer                    | Services                                                                                                                                                                                           |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Source                   | Amazon RDS for SQL Server (Express), private subnet, TLS enforced, password in Secrets Manager                                                                                                     |
| Compute                  | AWS Glue 6.0 (Spark, Python), shared PySpark library                                                                                                                                               |
| Storage                  | Amazon S3 (one bucket per zone), Apache Iceberg (format v2)                                                                                                                                        |
| Catalog                  | AWS Glue Data Catalog (metadata encrypted with KMS)                                                                                                                                                |
| Security                 | AWS KMS (one customer-managed key per zone), bucket policies (TLS-only, enforced key), least-privilege IAM roles, VPC endpoints, salted HMAC hashing of card numbers (salt in SSM Parameter Store) |
| Orchestration & alerting | AWS Glue Workflows, Amazon EventBridge, Amazon SNS                                                                                                                                                 |
| Consumption              | Amazon Athena, Amazon Quick Sight                                                                                                                                                                  |

---

## Data model

| Layer  | Table                                                               | Grain                               | Write pattern                                           |
| ------ | ------------------------------------------------------------------- | ----------------------------------- | ------------------------------------------------------- |
| Bronze | `order_items`, `order_item_options`, `order_items_keys`, `date_dim` | Source rows per `load_date`         | Overwrite the day's folder                              |
| Silver | `order_lines`                                                       | One row per order line              | Diff-then-MERGE, partitioned by `months(business_date)` |
| Silver | `order_line_options`                                                | One row per option on a line        | Diff-then-MERGE                                         |
| Silver | `orders`                                                            | One row per order                   | Rebuilt from lines                                      |
| Silver | `dim_customer`                                                      | One row per customer (Type 1)       | Rebuilt; includes business-account flag                 |
| Silver | `dim_restaurant`, `dim_date`, `ref_category_map`                    | Reference / dimension               | Rebuilt                                                 |
| Silver | `quarantine`                                                        | One row per rejected record         | Delete-then-append (rerun-safe)                         |
| Gold   | `fact_customer_daily_activity`                                      | Customer × purchase day             | 90-day window replace (whole months)                    |
| Gold   | `customer_profile_snapshot`                                         | Customer × month (point-in-time)    | Current month replaced nightly; past months frozen      |
| Gold   | `sales_daily`                                                       | Date × restaurant × category × hour | 90-day window replace                                   |
| Gold   | `restaurant_performance_monthly`                                    | Restaurant × month                  | Window replace                                          |
| Gold   | `loyalty_comparison_monthly`                                        | Month × member group                | Window replace                                          |
| Gold   | `clv_backtest`, `clv_model_params`                                  | Model evaluation and factors        | Delete-then-append                                      |
| Ops    | `pipeline_audit`                                                    | One row per job step event          | Append                                                  |

Business rules (revenue definition, deposits, test data, time zone, churn thresholds) are documented in [`docs/decisions.md`](docs/decisions.md).

---

## Pipeline

The daily Glue Workflow runs nine jobs; two of them in parallel:

```
extract → order-lines → order-line-options → deletes → orders ─┬→ dims ──────────────┬─(ALL)→ customer-snapshot → marts
                                                                └→ gold-customer-daily ┘
```

- **One date per run.** `RUN_DATE` is a workflow run property read by every job (`auto` = yesterday, resolved once by the first job), so a run that crosses midnight can't mix dates.
- **Every job is idempotent.** A failed run is **resumed** from the failed job; nothing upstream reruns.
- **Failures alert.** An EventBridge rule on Glue job state changes emails the job, state and error message.

Job parameters and the full run order are in [`docs/run-order.md`](docs/run-order.md).

---

## Key engineering decisions

| Decision                                                                                                                    | Why                                                                                                                                                              |
| --------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Diff-then-MERGE** using a business-column fingerprint (`record_hash`)                                                     | Iceberg copy-on-write rewrites whole files on MERGE; sending only new or changed rows avoided rewriting thousands of unchanged rows                              |
| **Soft deletes from a daily key snapshot** with a **circuit breaker** (max 1% of active rows) and a **snapshot-time guard** | SQL Server Express has no CDC. The breaker stops a broken extract from wiping Silver; the guard stops rows created after the snapshot from being falsely deleted |
| **Point-in-time snapshot** (`as_of_date`), including **as-of loyalty and business flags**                                   | Prevents look-ahead bias in history and in the CLV backtest                                                                                                      |
| **Window functions on full history, filter afterwards**                                                                     | Filtering first creates fake "new customers" and loses gaps at the window edge                                                                                   |
| **Window replace aligned to whole months**                                                                                  | Iceberg overwrite-by-filter drops whole files; month-aligned windows make it an atomic metadata operation                                                        |
| **Deterministic tie-breaks and `percent_rank`**                                                                             | Same data always produces the same home restaurant, tiers and RFM scores                                                                                         |
| **Model parameters in a table** (`clv_model_params`) with lineage columns on every prediction                               | The snapshot job contains no model constants; changing models is a parameter change, and every row records which model produced it                               |

---

## CLV model

**v1 formula:** next-12-month value = recent monthly spend rate × 12 × a retention factor by churn status (Active 1.0 / At risk 0.5 / Churned 0).

**Backtest:** predict as of Feb 2023, compare with actual spend Mar 2023 – Feb 2024. Factors were calibrated on the **Feb 2022** cutoff, whose outcome window closes before the test, so there is no leakage.

| Model                                                      | Total bias            | Worst tenure-group bias | Top-20% capture |
| ---------------------------------------------------------- | --------------------- | ----------------------- | --------------- |
| v1 (guessed factors)                                       | +135%                 | +573%                   | 0.747           |
| Naive baseline (next year = last year)                     | +54%                  | +124%                   | 0.736           |
| Calibrated by churn status                                 | +2.8% (errors cancel) | +162%                   | 0.749           |
| **Calibrated by status × tenure, 3-month floor (adopted)** | **−5.9%**             | **44%**                 | **0.769**       |

- WAPE was above 1.0 for every model: CLV is an **expected value over mostly-zero outcomes**, so the scorecard is bias per group plus ranking quality, not absolute error.
- The adopted model was **refit on the newest complete year** (Feb 2023 → Feb 2024) for production, excluding suspected business accounts.
- The pre-set winner rule was revised after the results (it rewarded error cancellation). This deviation is documented rather than hidden.

---

## Dashboards

Four Quick Sight sheets on Gold (SPICE): customer value (CLV, segments, churn), sales trends, top locations (revenue per active day), and loyalty. PDFs and screenshots are in [`dashboards/`](dashboards/), and the full specification (every visual, field well, filter and calculated field) is in [`dashboards/dashboard-spec.md`](dashboards/dashboard-spec.md).

---

## Operations

- **Audit table:** every job step writes STARTED / SUCCEEDED / FAILED with row counts, queryable in Athena.
- **Iceberg maintenance:** compaction → manifest rewrite → snapshot expiry (7 days, keep last 5) → orphan-file removal (dry run first, ≥ 3 days old, enforced in code).
- **Time travel** was used to recover the exact state of soft-deleted rows from a past snapshot.

---

## Limitations and future work

- Business accounts receive predictions from a model trained on individuals; they need their own model.
- `rows_written` in the audit table means different things in different jobs; standardize it to "rows actually inserted or updated."
- The audit table writes one file per event; batch audit rows per job instead of compacting afterwards.
- Bronze drawers are keyed only by `load_date`, so a full and an incremental extract for the same date collide; add `mode=` to the path.
- Late-arrival lateness can't be measured from a one-shot historical load; validate the 90-day window once daily runs accumulate.
- Tenure-dependent churn thresholds (mature "churned" customers still delivered ~40% of their run-rate).
- v2 CLV model with Spark MLlib, benchmarked against the calibrated v1.
- Quick Sight queries used the default Athena workgroup; production should route them through the governed workgroup (enforced result encryption and scan limits).

---

## Repository layout

```
.
├── README.md
├── architecture/          architecture diagram
├── glue/
│   ├── lib/               ltv_common.py (shared library)
│   ├── ingest/            source load and Bronze extract
│   ├── silver/            Silver jobs
│   ├── gold/              Gold jobs and the CLV backtest
│   └── ops/               maintenance and smoke test
├── reference/             category mapping (version-controlled reference data)
├── infra/                 IAM policies, bucket policies, EventBridge pattern, resource inventory
├── sql/                   Athena queries used for validation and analysis
├── dashboards/            dashboard PDFs, screenshots and specification
└── docs/                  decisions, run order, screenshots
```

---

## Cost

Built and run over about one week, then fully torn down. Total AWS cost: **$19.39** (largest items: RDS for SQL Server and Quick Sight). See [`infra/README.md`](infra/README.md) for the resource inventory and the teardown order.

## Dataset

Course dataset provided by Data Engineering Academy for educational use. Brand names in the data belong to their owners
