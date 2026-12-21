-- Athena queries used to validate and analyze the pipeline.
-- Run one statement at a time.

-- 1. Smoke tests: Athena reads the same Iceberg tables Spark wrote
SELECT COUNT(*) AS rows FROM ltv_gold.customer_profile_snapshot;           -- 370207
SELECT SUM(revenue) AS revenue FROM ltv_gold.sales_daily;                  -- 1771496.70

-- 2. Partition pruning (compare "Data scanned")
SELECT COUNT(*) FROM ltv_gold.customer_profile_snapshot WHERE snapshot_month = DATE '2024-02-01';

-- 3. Audit diary: failures with their reasons
SELECT event_ts, job_name, table_name, status, message
FROM ltv_ops.pipeline_audit
WHERE status = 'FAILED'
ORDER BY event_ts;

-- 4. Iceberg time travel: rows soft-deleted in a past snapshot
SELECT committed_at, snapshot_id, operation
FROM "ltv_silver"."order_lines$snapshots"
ORDER BY committed_at;

SELECT lineitem_id, is_deleted, deleted_at
FROM ltv_silver.order_lines FOR VERSION AS OF <snapshot_id>
WHERE lineitem_id IN ('<id_1>', '<id_2>', '<id_3>');

-- 5. Incremental extract cross-check against the full extract (expect n | n | 0 | 0)
WITH inc AS (
  SELECT lineitem_id, _window_start AS ws, _window_end AS we
  FROM ltv_bronze.order_items WHERE load_date = '<INCREMENTAL_DATE>'
),
win AS (SELECT MIN(ws) AS ws, MAX(we) AS we FROM inc),
full_in_window AS (
  SELECT f.lineitem_id
  FROM ltv_bronze.order_items f, win
  WHERE f.load_date = '<FULL_DATE>'
    AND f.creation_time_utc >= win.ws AND f.creation_time_utc < win.we
)
SELECT
  (SELECT COUNT(*) FROM inc) AS incremental_rows,
  (SELECT COUNT(*) FROM full_in_window) AS full_rows_in_window,
  (SELECT COUNT(*) FROM inc i WHERE NOT EXISTS (SELECT 1 FROM full_in_window f WHERE f.lineitem_id = i.lineitem_id)) AS only_in_incremental,
  (SELECT COUNT(*) FROM full_in_window f WHERE NOT EXISTS (SELECT 1 FROM inc i WHERE i.lineitem_id = f.lineitem_id)) AS only_in_full;

-- 6. Suspected business accounts: sizing
WITH per_user AS (
  SELECT user_id,
         SUM(orders) * 1.0 / COUNT(*) AS orders_per_day,
         MAX(restaurants_visited)     AS max_stores_in_one_day,
         SUM(revenue)                 AS revenue
  FROM ltv_gold.fact_customer_daily_activity
  GROUP BY user_id
)
SELECT (orders_per_day >= 4 OR max_stores_in_one_day >= 3) AS suspected_business,
       COUNT(*) AS customers,
       SUM(revenue) AS revenue,
       ROUND(SUM(revenue) * 100.0 / SUM(SUM(revenue)) OVER (), 2) AS revenue_share_pct
FROM per_user
GROUP BY 1;

-- 7. Loyalty program effect: before vs after joining, against non-members (difference-in-differences)
WITH members AS (
  SELECT user_id, first_loyalty_date AS anchor, 'Member' AS grp
  FROM ltv_silver.dim_customer
  WHERE first_loyalty_date BETWEEN DATE '2023-05-01' AND DATE '2023-10-31'
    AND NOT is_suspected_business
),
comparison AS (
  SELECT user_id, DATE '2023-08-01' AS anchor, 'Non-member' AS grp
  FROM ltv_silver.dim_customer
  WHERE (first_loyalty_date IS NULL OR first_loyalty_date > DATE '2023-10-30')
    AND NOT is_suspected_business
),
people AS (SELECT * FROM members UNION ALL SELECT * FROM comparison),
per_customer AS (
  SELECT p.grp, p.user_id,
    SUM(CASE WHEN f.business_date BETWEEN p.anchor - INTERVAL '90' DAY AND p.anchor - INTERVAL '1' DAY THEN f.revenue ELSE 0 END) AS before_spend,
    SUM(CASE WHEN f.business_date BETWEEN p.anchor + INTERVAL '1' DAY AND p.anchor + INTERVAL '90' DAY THEN f.revenue ELSE 0 END) AS after_spend,
    SUM(CASE WHEN f.business_date BETWEEN p.anchor - INTERVAL '90' DAY AND p.anchor - INTERVAL '1' DAY THEN f.orders ELSE 0 END) AS before_orders
  FROM people p
  JOIN ltv_gold.fact_customer_daily_activity f ON f.user_id = p.user_id
  GROUP BY p.grp, p.user_id
)
SELECT grp, COUNT(*) AS customers,
       ROUND(AVG(before_spend), 2) AS avg_spend_before,
       ROUND(AVG(after_spend), 2) AS avg_spend_after,
       ROUND(AVG(after_spend) - AVG(before_spend), 2) AS spend_change
FROM per_customer
WHERE before_orders > 0
GROUP BY grp ORDER BY grp;
-- Effect estimate = Member spend_change − Non-member spend_change  (+$32.00 per 90 days)
