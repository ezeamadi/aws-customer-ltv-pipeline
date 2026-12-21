# Infrastructure

Built through the AWS console (no CLI or IaC) in `us-east-1`, then fully torn down. Account IDs, key IDs and secret ARNs are replaced with placeholders.

## Resource inventory

| Area | Resources |
|---|---|
| **KMS** | One customer-managed key per zone: Bronze, curated (Silver + Gold), ops (catalog metadata, artifacts, audit) |
| **S3** | `ltv-bronze-*`, `ltv-silver-*`, `ltv-gold-*`, `ltv-artifacts-*` (scripts, library, temp, Spark UI logs, audit table), `ltv-athena-results-*`. Policies: TLS-only; data buckets also deny uploads with the wrong KMS key |
| **Network** | VPC with private subnets; gateway endpoint for S3; interface endpoints for Secrets Manager, CloudWatch Logs, Glue and STS (created only while the source was in use); security groups for Glue, RDS and endpoints (self-referencing Glue SG) |
| **Source** | RDS for SQL Server Express (`rds.force_ssl=1`), password managed in Secrets Manager |
| **Glue** | JDBC connection; ingest role (VPC jobs) and transform role (lakehouse jobs); 16 jobs; workflow with 8 triggers; Data Catalog with metadata encryption; crawler for Bronze |
| **Secrets** | Card-hash salt in SSM Parameter Store (SecureString) |
| **Alerting** | EventBridge rule on Glue job state changes → SNS topic (email) |
| **Consumption** | Athena workgroup (enforced KMS result encryption, 1 GB per-query scan limit); Quick Sight |

## Folders

| Folder | Contents |
|---|---|
| `iam/` | Inline policies of the ingest, transform and Quick Sight roles |
| `s3-bucket-policies/` | One policy per bucket |
| `eventbridge/` | Event pattern for Glue job failures |

## Teardown order

Quick Sight → Glue triggers, workflow, jobs, crawler, connection → EventBridge rule and SNS topic → Athena workgroup → Glue databases, then catalog encryption **off** → RDS (deletion protection off first) and its groups → SSM parameter → S3 buckets (empty, then delete) → VPC → KMS keys (schedule deletion, 7 days) → IAM roles → CloudWatch log groups.

The catalog encryption setting must be switched off **before** its KMS key is deleted; otherwise the account's Glue Data Catalog becomes unusable.
