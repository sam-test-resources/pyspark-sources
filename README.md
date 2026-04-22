# NNN Spark Jobs

Production PySpark + AWS job repository for the **NNN (National NextGen Network)** Data Engineering team.

This repository contains **20 production-grade PySpark job scripts** and **10 AWS Lambda functions** organised by business domain, plus a shared utility library. It is used as a **convention reference** by the SPARK Scaffolding Agent: the agent analyses its patterns and applies the same conventions to every newly generated Spark job.

---

## Repository Structure

```
nnn_spark_jobs/
├── lib/                          # Shared library — install as nnn_spark_lib
│   ├── __init__.py
│   ├── config.py                 # Layered JobConfig loader (yaml + env vars + args)
│   ├── logging_utils.py          # Structured JSON logger
│   ├── spark_session.py          # SparkSession factory (NNN standard config)
│   ├── s3_utils.py               # S3 Parquet I/O and canonical path builder
│   ├── glue_utils.py             # Glue Data Catalog partition registration
│   ├── transforms.py             # melt(), deduplicate(), scd2, rolling aggregates
│   ├── dq_checks.py              # Chainable DataQualityChecker
│   ├── secrets.py                # Secrets Manager / SSM wrapper (cached)
│   └── alerts.py                 # SNS + Slack notifications from Spark driver
│
├── jobs/
│   ├── network/                  # Network performance, capacity, fault history
│   ├── customer/                 # RSP activations, churn features, service history
│   ├── wholesale/                # CVC billing reconciliation, billing history backfill
│   ├── field_ops/                # Technician performance, FSA history backfill
│   ├── finance/                  # Revenue recognition, deferred revenue schedule
│   ├── compliance/               # ACCC metrics, SLA breach analysis
│   ├── infrastructure/           # Node telemetry, PON splitter utilisation, asset backfill
│   └── integrations/             # SFTP ingest, Kafka CDR landing, legacy migration
│
├── lambdas/                      # AWS Lambda functions (one directory per function)
│   ├── nnn_emr_job_trigger/
│   ├── nnn_glue_partition_registrar/
│   ├── nnn_dq_result_router/
│   ├── nnn_s3_landing_validator/
│   ├── nnn_sftp_ingest_poller/
│   ├── nnn_emr_cluster_autoscaler/
│   ├── nnn_compliance_report_publisher/
│   ├── nnn_dead_letter_requeue/
│   ├── nnn_secret_rotation_notifier/
│   └── nnn_pipeline_heartbeat_monitor/
│
├── conf/
│   ├── base.yaml                 # Default config values (all environments)
│   ├── prod.yaml                 # Production overrides
│   ├── staging.yaml
│   └── dev.yaml
│
├── scripts/
│   ├── submit_emr.sh             # Submit a PySpark step to a running EMR cluster
│   ├── submit_glue.sh            # Start an AWS Glue job run
│   └── bootstrap_emr.sh          # EMR bootstrap: install nnn_spark_lib on nodes
│
├── tests/
│   ├── conftest.py               # Shared SparkSession fixture, mock JobConfig
│   ├── lib/                      # Unit tests for shared library modules
│   └── jobs/                     # Unit tests mirroring jobs/ structure
│
├── infra/
│   ├── emr_cluster_config.json
│   └── iam_policies/
│
├── pyproject.toml
├── setup.cfg
└── .env.example
```

---

## Job Inventory

### Job Types

| Type | Description |
|------|-------------|
| **Batch** | Standard extract → transform → load on EMR or Glue |
| **Melt** | Wide-to-long reshape using `lib.transforms.melt()` — normalises columnar metric tables into analytics-ready event streams |
| **Anvil** | Heavy-duty reprocessing: historical backfills, multi-source reconciliation, data lake compaction. Uses date-range loops and S3 checkpointing. |

---

### Network Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_cvc_throughput_aggregation_daily.py` | Batch | Daily 03:00 | 2 h | S3 raw CVC telemetry Parquet | `nnn_network.cvc_throughput_daily` |
| `nnn_poi_traffic_wide_to_long_weekly.py` | Melt | Monday 04:00 | 3 h | S3 wide POI traffic weekly | `nnn_network.poi_traffic_long_weekly` |
| `nnn_fault_history_backfill_anvil.py` | Anvil | On-demand | — | S3 ServiceNow outage CSV archive | `nnn_network.outage_incidents` |

### Customer Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_rsp_activation_sla_daily.py` | Batch | Daily 06:00 | 2 h | S3 Oracle OSS activation extract | `nnn_customer.rsp_activation_sla` |
| `nnn_customer_churn_features_daily.py` | Batch | Daily 07:00 | 3 h | S3 activations + NPS + outage history | `nnn_ml.churn_features` |
| `nnn_service_history_pivot_melt_weekly.py` | Melt | Tuesday 05:00 | 3 h | S3 wide service history | `nnn_customer.service_event_long_weekly` |

### Wholesale Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_cvc_billing_reconciliation_daily.py` | Batch | Daily 08:00 | 2 h | S3 CVC billing lines + metered throughput | `nnn_wholesale.cvc_billing_reconciliation` |
| `nnn_wholesale_backfill_billing_history_anvil.py` | Anvil | On-demand | — | S3 legacy billing CSV archive | `nnn_wholesale.billing_history` |

### Field Operations Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_fsa_technician_performance_weekly.py` | Batch | Monday 06:00 | 3 h | S3 FSA completed records | `nnn_field_ops.technician_performance_weekly` |
| `nnn_field_ops_history_backfill_anvil.py` | Anvil | On-demand | — | S3 legacy + ServiceNow FSA exports | `nnn_field_ops.fsa_unified` |

### Finance Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_revenue_line_item_daily.py` | Batch | Daily 09:00 | 3 h | S3 Oracle EBS AR extract | `nnn_finance.revenue_line_item` |
| `nnn_deferred_revenue_schedule_melt_monthly.py` | Melt | 3rd of month 08:00 | 4 h | S3 wide deferred revenue table | `nnn_finance.deferred_revenue_schedule` |

### Compliance Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_accc_performance_metrics_weekly.py` | Batch | Thursday 05:00 | 4 h | S3 activation SLA + outage + CVC data | `nnn_compliance.accc_metrics` |
| `nnn_sla_breach_wide_to_long_melt_weekly.py` | Melt | Thursday 07:00 | 3 h | S3 wide SLA summary | `nnn_compliance.sla_breach_long` |

### Infrastructure Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_node_telemetry_aggregation_hourly.py` | Batch | Every :15 | 45 min | S3 SNMP/NetFlow JSON files | `nnn_infrastructure.node_telemetry_hourly` |
| `nnn_pon_splitter_utilisation_weekly.py` | Batch | Sunday 02:00 | 3 h | S3 splitter inventory + port assignments | `nnn_infrastructure.pon_splitter_utilisation` |
| `nnn_infrastructure_asset_backfill_anvil.py` | Anvil | On-demand | — | S3 legacy NI + current NI exports | `nnn_infrastructure.asset_history` |

### Integrations Domain

| Job File | Type | Schedule (AEST) | SLA | Source | Target |
|---|---|---|---|---|---|
| `nnn_sftp_rsp_billing_ingest_daily.py` | Batch | Daily 19:00 | 2 h | S3 SFTP-landed RSP billing CSVs | `nnn_wholesale.rsp_billing_statements` |
| `nnn_kafka_cdr_stream_landing_daily.py` | Batch | Daily 04:00 | 2 h | S3 Kinesis Firehose CDR JSON | `nnn_network.cdr_daily` |
| `nnn_legacy_billing_migration_anvil.py` | Anvil | On-demand | — | S3 MS SQL legacy billing CSV export | `nnn_finance.legacy_billing_history` |

---

## Lambda Function Inventory

| Function | Trigger | Purpose |
|---|---|---|
| `nnn_emr_job_trigger` | EventBridge / direct invoke | Submits a PySpark step to a running EMR cluster; reads cluster ID from SSM |
| `nnn_glue_partition_registrar` | S3 `ObjectCreated` | Parses Hive-style key=value path, registers new partition in Glue Data Catalog |
| `nnn_dq_result_router` | SQS | Routes DQ results: PASS → CloudWatch, WARN → Slack, FAIL → Slack + PagerDuty P2 |
| `nnn_s3_landing_validator` | S3 `ObjectCreated` | Validates filename pattern, size, and encoding; quarantines bad files to `_invalid/` |
| `nnn_sftp_ingest_poller` | EventBridge (every 15 min) | Polls RSP SFTP server via paramiko; copies new billing files to S3 landing zone |
| `nnn_emr_cluster_autoscaler` | CloudWatch alarm | Adds spot task-fleet capacity when pending YARN containers exceed threshold |
| `nnn_compliance_report_publisher` | SNS (ACCC job completion) | Converts ACCC Parquet output to JSON + XLSX and uploads to compliance S3 bucket |
| `nnn_dead_letter_requeue` | EventBridge (hourly) | Retries recoverable DLQ messages (≤ 3 attempts); parks permanent failures in DynamoDB |
| `nnn_secret_rotation_notifier` | Secrets Manager rotation event | Sends Slack notification to `#de-platform` on secret rotation completion or failure |
| `nnn_pipeline_heartbeat_monitor` | EventBridge (every 30 min) | Queries CloudWatch Logs Insights for job completion heartbeats; pages on SLA miss |

---

## NNN Team Conventions

All jobs in this repository follow a strict set of conventions. The SPARK Scaffolding Agent learns these patterns and applies them to every generated Spark job.

### Job and File Naming

| Object | Pattern | Example |
|--------|---------|---------|
| Job file | `nnn_{domain}_{description}_{frequency}.py` | `nnn_cvc_throughput_aggregation_daily.py` |
| Anvil jobs | suffix `_anvil` or `_backfill_anvil` | `nnn_fault_history_backfill_anvil.py` |
| Melt jobs | suffix `_melt` or `_wide_to_long` | `nnn_poi_traffic_wide_to_long_weekly.py` |
| Spark app name | `NNN_{DOMAIN}_{DESCRIPTION}` (uppercase) | `NNN_NETWORK_CVC_THROUGHPUT` |
| Glue database | `nnn_{domain}` | `nnn_network`, `nnn_finance` |
| Job constant | `_JOB_NAME = "nnn_{domain}_{description}"` | `_JOB_NAME = "nnn_cvc_throughput_aggregation"` |

### Standard Entrypoint Pattern

Every job file follows this exact structure:

```python
"""
Owner:    nnn-data-engineering
Domain:   network
Type:     Batch
Schedule: Daily 03:00 AEST
SLA:      2 hours
Source:   s3://nnn-data-lake-{env}/network/cvc_raw/run_date={run_date}/
Target:   nnn_network.cvc_throughput_daily
Steps:
  1. Read raw CVC Parquet from S3
  2. Aggregate to daily POI+RSP summaries
  3. DQ gate, write output, register Glue partition
"""
from __future__ import annotations
import argparse
import time

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from lib.config import load_config
from lib.logging_utils import get_logger
from lib.spark_session import build_spark_session
from lib.s3_utils import read_parquet, write_parquet, s3_partition_path
from lib.glue_utils import register_partition
from lib.transforms import add_audit_columns
from lib.dq_checks import DataQualityChecker
from lib.alerts import publish_job_success, publish_job_failure

_JOB_NAME = "nnn_cvc_throughput_aggregation"


def extract(spark: SparkSession, cfg, log) -> DataFrame:
    path = s3_partition_path(cfg.s3_bucket, "network", "cvc_raw", cfg.run_date)
    log.info("Reading source", extra={"path": path})
    return read_parquet(spark, path)


def transform(df: DataFrame, cfg, log) -> DataFrame:
    ...


def load(df: DataFrame, cfg, log) -> None:
    out = s3_partition_path(cfg.s3_bucket, "network", "cvc_throughput_daily", cfg.run_date)
    write_parquet(df, out, partition_cols=["run_date"])
    register_partition("nnn_network", "cvc_throughput_daily", out, {"run_date": cfg.run_date})
    log.info("Written output", extra={"path": out, "rows": df.count()})


def main(args: argparse.Namespace) -> None:
    cfg = load_config(run_date=args.run_date, env=args.env)
    log = get_logger(__name__, job_name=_JOB_NAME, run_id=cfg.run_id)
    spark = build_spark_session(f"NNN_{_JOB_NAME.upper()}")
    t0 = time.time()
    try:
        df_raw = extract(spark, cfg, log)
        df_clean = transform(df_raw, cfg, log)
        (DataQualityChecker(df_clean, job_name=_JOB_NAME, cfg=cfg)
            .expect_row_count(min_rows=500)
            .expect_no_nulls(["poi_id", "rsp_id"])
            .run())
        load(df_clean, cfg, log)
        publish_job_success(_JOB_NAME, row_count=df_clean.count(), duration_secs=time.time() - t0, cfg=cfg)
    except Exception as exc:
        publish_job_failure(_JOB_NAME, error=exc, cfg=cfg)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=_JOB_NAME)
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--env", default="prod")
    main(parser.parse_args())
```

### Anvil Job Additions

Anvil jobs extend the standard pattern with three required additions:

```python
# 1. Additional args
parser.add_argument("--start-date", required=True, help="YYYY-MM-DD")
parser.add_argument("--end-date",   required=True, help="YYYY-MM-DD")

# 2. Checkpoint directory (set before the date loop)
spark.sparkContext.setCheckpointDir(f"{cfg.checkpoint_dir}/{_JOB_NAME}")

# 3. Date-partition loop with per-partition DQ and dynamic overwrite
for date in date_range(args.start_date, args.end_date):
    df = process_partition(spark, cfg, log, date)
    # ... DQ checks per partition ...
    write_parquet(df, s3_partition_path(..., date), mode="overwrite")
    if should_checkpoint(date):
        df.checkpoint()
```

`spark.sql.sources.partitionOverwriteMode = dynamic` (set in `build_spark_session`) ensures only touched partitions are replaced during a partial re-run.

### Melt Job Pattern

Melt jobs use `lib.transforms.melt()` to reshape wide analytical tables into long normalised format:

```python
from lib.transforms import melt

# Input: wide DataFrame with one column per RSP
# poi_id | run_week | rsp_001_gbps | rsp_002_gbps | rsp_003_gbps
# P01    | 2024-W01 |     12.4     |     8.1      |    19.7

df_long = melt(
    df,
    id_vars=["poi_id", "run_week"],
    value_vars=[c for c in df.columns if c.endswith("_gbps")],
    var_name="rsp_column",
    value_name="gbps",
)
# Output: poi_id | run_week | rsp_column    | gbps
#         P01    | 2024-W01 | rsp_001_gbps  | 12.4
#         P01    | 2024-W01 | rsp_002_gbps  |  8.1
```

### Config Pattern

Jobs receive runtime parameters through two layers:

1. `conf/{env}.yaml` loaded at startup — S3 bucket names, Glue DB prefix, DQ thresholds, alerting config.
2. `--run-date` and `--env` CLI args passed at `spark-submit` / EMR step time — the only per-run variables.

The same job binary runs in dev, staging, and prod without code changes.

```python
cfg = load_config(run_date=args.run_date, env=args.env)
# cfg.s3_bucket  → "nnn-data-lake-prod"
# cfg.run_date   → "2024-01-15"
# cfg.run_id     → "a3f2b1c9-..."   (uuid, auto-generated)
```

### S3 Path Convention

All output paths follow the Hive-compatible partition convention:

```
s3://nnn-data-lake-{env}/{domain}/{table}/run_date={YYYY-MM-DD}/part-*.parquet
```

Helper: `s3_partition_path(bucket, domain, table, run_date)` from `lib.s3_utils`.

Anvil jobs write to a staging prefix first (`_anvil_staging/{job}/{partition}/`) and rename to the final prefix only after DQ checks pass.

### Data Quality Gate

Every job runs `DataQualityChecker` before writing output. The gate is mandatory — jobs that skip it will be rejected in code review.

```python
(DataQualityChecker(df, job_name=_JOB_NAME, cfg=cfg)
    .expect_row_count(min_rows=100)
    .expect_no_nulls(["service_id", "run_date"])
    .expect_unique(["service_id"])
    .expect_freshness("run_date", max_lag_hours=25)
    .run())
# PASS  → continues
# WARN  → continues, Slack notification via nnn_dq_result_router Lambda
# FAIL  → raises ValueError, job aborts, PagerDuty P2 alert
```

### Structured Logging

All log statements use `log.info("message", extra={...})`. The JSON formatter emits:

```json
{"timestamp": "2024-01-15T03:12:44Z", "level": "INFO", "logger": "jobs.network.nnn_cvc_throughput", "job_name": "nnn_cvc_throughput_aggregation", "run_id": "a3f2b1c9", "input_rows": 84200, "output_rows": 3100, "message": "Transform complete"}
```

Standard extra keys: `path`, `rows`, `input_rows`, `output_rows`, `duration_ms`, `partition`, `domain`.

### Glue Catalog Registration

Every job registers its output partition after writing:

```python
register_partition(
    database="nnn_network",
    table="cvc_throughput_daily",
    s3_location=out_path,
    partition_values={"run_date": cfg.run_date},
)
```

This makes the partition immediately queryable by Athena and Redshift Spectrum without a crawler.

### Operator Selection

| Source | Approach |
|--------|----------|
| S3 Parquet | `read_parquet(spark, path)` from `lib.s3_utils` |
| S3 JSON (newline-delimited) | `spark.read.json(path)` |
| S3 CSV | `spark.read.csv(path, schema=..., header=True, mode="PERMISSIVE")` |
| Oracle / MS SQL | `spark.read.jdbc(url, table, properties=creds._asdict())` — credentials via `get_db_credentials()` |
| Kafka (batch window) | Read from S3 Firehose landing zone; do not use Spark Structured Streaming in batch jobs |

---

## Shared Library Reference — `lib/`

### `lib/config.py`

```python
@dataclass(frozen=True)
class JobConfig:
    env: str            # "prod" | "staging" | "dev"
    run_date: str       # "YYYY-MM-DD"
    run_id: str         # uuid4 string
    s3_bucket: str      # "nnn-data-lake-{env}"
    glue_db_prefix: str # "nnn"
    checkpoint_dir: str # "s3://{s3_bucket}/_checkpoints"
    alerts_enabled: bool

def load_config(run_date: str | None = None, env: str | None = None) -> JobConfig
```

### `lib/logging_utils.py`

```python
def get_logger(name: str, *, job_name: str, run_id: str) -> logging.Logger
# Returns a JSON-formatting logger. Call once at the top of main().
# Usage: log = get_logger(__name__, job_name=_JOB_NAME, run_id=cfg.run_id)
```

### `lib/spark_session.py`

```python
def build_spark_session(app_name: str, extra_conf: dict | None = None) -> SparkSession
# Standard NNN config: AQE on, dynamic partition overwrite, Kryo, S3A fast upload,
# Hive catalog (activates Glue metastore on EMR). extra_conf overrides defaults.
```

### `lib/s3_utils.py`

```python
def s3_partition_path(bucket: str, domain: str, table: str, run_date: str) -> str
def read_parquet(spark: SparkSession, path: str) -> DataFrame
def write_parquet(df: DataFrame, path: str, *, partition_cols: list[str] | None = None, mode: str = "overwrite") -> None
def list_s3_prefixes(bucket: str, prefix: str) -> list[str]
```

### `lib/glue_utils.py`

```python
def register_partition(database: str, table: str, s3_location: str, partition_values: dict[str, str]) -> None
def ensure_database(database: str) -> None
```

### `lib/transforms.py`

```python
def melt(df, id_vars, value_vars, var_name="variable", value_name="value") -> DataFrame
# Wide-to-long reshape. Uses explode(array(struct(...))) — single pass, no unions.

def deduplicate(df, key_cols, order_col, descending=True) -> DataFrame
# Window-based dedup: keeps one row per key_cols, ordered by order_col.

def add_audit_columns(df, *, job_name: str, run_id: str) -> DataFrame
# Appends: _loaded_at (current_timestamp), _job_name, _run_id.

def add_scd2_columns(df, key_cols, ts_col) -> DataFrame
# Adds: valid_from, valid_to (null), is_current (True).

def compute_rolling_aggregates(df, group_cols, metric_col, order_col, windows: list[int]) -> DataFrame
# For each w in windows: adds column f"{metric_col}_avg_{w}d" via Spark Window.
```

### `lib/dq_checks.py`

```python
class DataQualityChecker:
    def __init__(self, df: DataFrame, *, job_name: str, cfg: JobConfig)
    def expect_row_count(self, min_rows: int, max_rows: int | None = None) -> Self
    def expect_no_nulls(self, columns: list[str]) -> Self
    def expect_unique(self, columns: list[str], warn_only: bool = False) -> Self
    def expect_freshness(self, date_col: str, max_lag_hours: int) -> Self
    def run(self) -> DQResult   # raises ValueError on FAIL
```

### `lib/secrets.py`

```python
@dataclass
class DbCredentials:
    host: str; port: int; user: str; password: str; database: str

def get_secret(secret_name: str) -> dict
def get_db_credentials(system: str, env: str = "prod") -> DbCredentials
def get_parameter(param_name: str) -> str
# All results cached in-process — safe to call per-task in a date-range loop.
```

### `lib/alerts.py`

```python
def publish_job_success(job_name: str, *, row_count: int, duration_secs: float, cfg: JobConfig) -> None
def publish_job_failure(job_name: str, *, error: Exception, cfg: JobConfig) -> None
def publish_dq_warning(job_name: str, *, dq_result, cfg: JobConfig) -> None
# All three: format [NNN][{env}] message, post to SNS if cfg.alerts_enabled, always log.
# SNS failures are swallowed — a notification outage never kills the job.
```

---

## Running Jobs

### Local (dev)

```bash
# Install dependencies
pip install -e ".[dev]"

# Set local env
cp .env.example .env
# edit .env: NNN_ENV=dev, AWS_DEFAULT_REGION=ap-southeast-2

# Submit locally (uses local SparkSession)
python jobs/network/nnn_cvc_throughput_aggregation_daily.py \
  --run-date 2024-01-15 \
  --env dev
```

### EMR (production)

```bash
# Submit a single job step to a running cluster
./scripts/submit_emr.sh jobs/network/nnn_cvc_throughput_aggregation_daily --run-date 2024-01-15 prod

# Script reads cluster ID from SSM: /nnn/prod/emr/cluster_id
# Polls step status every 30s and exits with the step's exit code
```

### AWS Glue

```bash
./scripts/submit_glue.sh nnn_cvc_throughput_aggregation_daily 2024-01-15 prod
```

### Anvil jobs (date-range backfill)

```bash
python jobs/network/nnn_fault_history_backfill_anvil.py \
  --start-date 2020-01-01 \
  --end-date   2024-12-31 \
  --env prod
```

---

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `NNN_ENV` | No | `prod` | Runtime environment: `prod`, `staging`, `dev` |
| `NNN_RUN_DATE` | No | — | Override run date (YYYY-MM-DD); normally passed as CLI arg |
| `NNN_ALERTS_ENABLED` | No | `true` in prod | Set `false` to suppress SNS/Slack in non-prod runs |
| `AWS_DEFAULT_REGION` | Yes | — | `ap-southeast-2` (Sydney) |
| `NNN_DATA_LAKE_BUCKET` | No | `nnn-data-lake-{env}` | Override data lake bucket name |
| `NNN_SNS_TOPIC_ARN` | Yes (prod) | — | SNS topic ARN for pipeline alerts |
| `NNN_SLACK_WEBHOOK_URL` | Yes (prod) | — | Slack incoming webhook for `#de-alerts` |
| `NNN_PAGERDUTY_ROUTING_KEY` | Yes (prod) | — | PagerDuty Events v2 integration key |
| `NNN_EMR_CLUSTER_ID` | No | (SSM) | Override EMR cluster ID for `submit_emr.sh` |
| `NNN_HEARTBEAT_CONFIG` | No | `[]` | JSON array of heartbeat monitor job specs |
| `NNN_DLQ_URLS` | No | — | Comma-separated SQS DLQ URLs for `nnn_dead_letter_requeue` |

---

## Usage as SPARK Scaffolding Agent Input

This repository is a **convention learning source** for the SPARK Scaffolding Agent. The agent accepts two inputs:

1. **Pipeline requirement** — plain-English description of the new PySpark job.
2. **GitHub repository URL** — URL of this repository or a fork.

The workflow:
1. Clones this repo into its working directory.
2. Scans all `.py` files in `jobs/` to extract naming conventions, import patterns, `build_spark_session` usage, DQ gate patterns, and source/target integration patterns.
3. Scans `lib/` to understand the shared API it must call.
4. Generates a new production-ready PySpark job following these conventions exactly.
5. Self-reviews for requirements coverage and PySpark best practices.

**Example scaffolding request:**

```
GitHub repo: https://github.com/your-org/nnn_spark_jobs

Requirement:
Build a weekly Batch job that reads customer service eligibility records
from Snowflake (CUSTOMER.SERVICE_ELIGIBILITY_CURRENT) via JDBC, joins with
the churn feature store on S3, flags high-risk customers (churn_score > 0.7),
and writes the output to s3://nnn-data-lake-prod/ml/churn_risk_weekly/.
Schedule: Sunday 03:00 AEST. SLA: 4 hours.
```

---

## Domain Glossary

| Term | Meaning |
|------|---------|
| RSP | Retail Service Provider — ISPs that sell NNN connectivity to end customers |
| CVC | Connectivity Virtual Circuit — bandwidth capacity purchased by RSPs |
| AVC | Access Virtual Circuit — individual end-user service connection |
| POI | Point of Interconnect — handover point between NNN and RSP network |
| FSA | Field Service Appointment — scheduled technician visit |
| CSG | Customer Service Guarantee — regulatory obligation; breaches attract $25/day penalties |
| ACCC | Australian Competition and Consumer Commission — broadband performance reporting obligations |
| NMS | Network Management System — internal tool monitoring link-level metrics |
| PON | Passive Optical Network — fibre access technology |
| FW | Fixed Wireless — base-station-based broadband technology |
| MSF | Mass Service Failure — outage affecting >2500 premises; triggers ACCC regulatory reporting |
| CDR | Call/Connection Data Record — usage/session records from mediation systems |
| NOC | Network Operations Centre — 24/7 network monitoring team |
| AASB 15 | Australian accounting standard for revenue recognition (connection fee amortisation) |
| EVM | Earned Value Management — project performance metrics (SPI, CPI, EAC) |
| SLA | Service Level Agreement — contractual delivery time targets |
| DQ | Data Quality — automated checks run before every job writes output |
| Anvil | Internal name for heavy-duty backfill / reprocessing jobs |
| Melt | Internal name for wide-to-long reshape jobs using `lib.transforms.melt()` |
