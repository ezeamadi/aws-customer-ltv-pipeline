# Dashboard specification (Quick Sight)

**Data source:** Athena (`AwsDataCatalog`, database `ltv_gold`). All datasets imported to **SPICE**.

| Dataset | Table | Rows at build time |
|---|---|---|
| `ltv-customer-snapshot` | `customer_profile_snapshot` | 370,207 |
| `ltv-sales-daily` | `sales_daily` | 126,079 |
| `ltv-restaurants` | `restaurant_performance_monthly` | 579 |
| `ltv-loyalty` | `loyalty_comparison_monthly` | 59 |

## Sheet 1: Customer value (`ltv-customer-snapshot`)
**Sheet filter:** exclude `rfm_segment = Business` (this sheet describes people).

| Visual | Type | Field wells |
|---|---|---|
| Predicted CLV over time | Line | X: `snapshot_month` · Value: `predicted_clv_12m` (Sum) |
| Segment mix over time | 100% stacked bar | X: `snapshot_month` · Value: `user_id` (Count) · Group: `rfm_segment` |
| Churn status over time | Stacked bar | X: `snapshot_month` · Value: `user_id` (Count) · Group: `churn_status` |
| CLV tiers, latest month | Donut | Group: `clv_tier` · Value: `user_id` (Count) · filter `snapshot_month = 2024-02-01` |
| Predicted CLV, latest month | KPI | Value: `predicted_clv_12m` (Sum) · filter `snapshot_month = 2024-02-01` → **$379,372.82** (individuals) |

## Sheet 2: Sales trends (`ltv-sales-daily`)

| Visual | Type | Field wells |
|---|---|---|
| Revenue by month | Line | X: `business_date` (month) · Value: `revenue` (Sum) |
| Revenue by category group | Stacked bar | X: `business_date` (month) · Value: `revenue` · Group: `category_group` |
| When people order | Heat map | Rows: `weekday` = `extract('WD', {business_date})` · Columns: `order_hour_local` · Value: `revenue` |
| Anonymous revenue share | KPI | `anonymous_share` = `sum({anonymous_revenue}) / sum({revenue})` (percent) → **9.25%** |

*Design note:* `sales_daily` stores the identified/anonymous split as two columns (wide format), which suits reconciliation in SQL but can't feed a pie chart; a KPI is used instead.

## Sheet 3: Top locations (`ltv-restaurants`)

| Visual | Type | Field wells |
|---|---|---|
| Ranking, latest full month | Horizontal bar | Y: `restaurant_id` · Value: `revenue_per_active_day` · descending · filter `month = 2024-01-01` |
| Revenue per active day over time | Line | X: `month` · Value: `revenue_per_active_day` · Color: `restaurant_id` |
| Detail | Table | `month`, `restaurant_id`, `revenue`, `active_days`, `revenue_per_active_day`, `revenue_per_day_rank`, `is_partial_month` |

## Sheet 4: Loyalty (`ltv-loyalty`)
Aggregation **Average** (each row is already a monthly average; Sum would add the two groups together).

| Visual | Type | Field wells |
|---|---|---|
| 12-month spend: members vs non-members | Line | X: `snapshot_month` · Value: `avg_spend` · Color: `member_group` |
| Repeat rate | Line | X: `snapshot_month` · Value: `repeat_rate` · Color: `member_group` |
| Order AOV: loyalty vs non-loyalty orders | Line | X: `snapshot_month` · Values: `loyalty_order_aov`, `non_loyalty_order_aov` |
| Insight | Text | Launched March 2023 · members spend 2.3× more, largely self-selection · before/after estimate ≈ +$32 per member per 90 days (upper bound) |
