# YouTube Trending Data Pipeline

A production-grade, serverless ETL pipeline that ingests YouTube trending video data across **10 regions**, transforms it through a **Medallion Architecture** (Bronze → Silver → Gold), enforces automated data quality gates, and produces analytics-ready aggregations — fully orchestrated by AWS Step Functions.

![Architecture Diagram](YouTube%20Trending%20Data%20Pipeline.png)

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Pipeline Results](#pipeline-results)
- [Project Structure](#project-structure)
- [Data Flow](#data-flow)
- [Gold Layer Output Tables](#gold-layer-output-tables)
- [AWS Infrastructure Setup](#aws-infrastructure-setup)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Running the Pipeline](#running-the-pipeline)
- [Monitoring and Alerting](#monitoring-and-alerting)
- [Supported Regions](#supported-regions)
- [Data Sources](#data-sources)

---

## Overview

This pipeline automates the end-to-end process of collecting, cleaning, and analyzing YouTube trending video data across 10 global regions. It handles:

- **Live ingestion** via YouTube Data API v3 triggered on a schedule
- **Historical backfill** from the Kaggle YouTube Trending Dataset (375K+ rows)
- **Automated cleansing** — encoding normalization, deduplication, schema enforcement
- **Data quality gates** — 9-point validation before Gold layer promotion
- **Business aggregations** — 3 Gold tables ready for Athena and QuickSight

---

## Architecture

The pipeline follows the **Medallion Architecture** pattern:

```
YouTube API / Kaggle
        │
        ▼
  ┌─────────────┐
  │   BRONZE    │  Raw CSV + JSON  (S3)
  │  S3 Bucket  │  Partitioned by region
  └──────┬──────┘
         │  AWS Glue + Lambda
         ▼
  ┌─────────────┐
  │   SILVER    │  Cleansed Parquet (S3)
  │  S3 Bucket  │  Schema enforced, deduped
  └──────┬──────┘
         │  Lambda DQ Gate (9 checks)
         ▼
  ┌─────────────┐
  │    GOLD     │  Business Aggregations (S3)
  │  S3 Bucket  │  trending / channel / category analytics
  └──────┬──────┘
         │
         ▼
  Athena + QuickSight
```

**Orchestration**: AWS Step Functions coordinates ingestion → transform → DQ gate → aggregation → SNS notification, with retry logic and parallel Silver transforms.

---

## Tech Stack

| Component         | Technology                        |
|-------------------|-----------------------------------|
| **Compute**       | AWS Lambda (Python 3.11), AWS Glue (PySpark) |
| **Storage**       | Amazon S3 (Parquet, Snappy compression) |
| **Orchestration** | AWS Step Functions                |
| **Scheduling**    | Amazon EventBridge                |
| **Metadata**      | AWS Glue Data Catalog             |
| **Query Engine**  | Amazon Athena                     |
| **Alerting**      | Amazon SNS                        |
| **Monitoring**    | Amazon CloudWatch                 |
| **Security**      | AWS IAM (least privilege, 3 roles)|
| **Languages**     | Python 3, PySpark, SQL            |
| **Libraries**     | Boto3, AWS Wrangler, Pandas       |

---

## Pipeline Results

Real numbers from a live pipeline run:

| Stage | Metric | Value |
|---|---|---|
| **Bronze** | Regions loaded | 10 / 10 |
| **Bronze** | Raw rows ingested | 375,942 |
| **Silver** | Rows after cleansing + dedup | 361,424 |
| **Silver** | Null video_ids | 0% |
| **Silver** | Null titles | 0% |
| **Silver** | DQ checks passed | 9 / 9 ✅ |
| **Gold** | `trending_analytics` rows | 1,967 |
| **Gold** | `channel_analytics` rows | 45,601 |
| **Gold** | `category_analytics` rows | 26,681 |

---

## Project Structure

```
├── data/                          # Kaggle CSV + JSON source files (local)
├── data_quality/
│   └── dq_lambda.py               # Data quality Lambda (9 checks)
├── glue_jobs/
│   ├── bronze_to_silver_statistics.py   # Bronze → Silver ETL (PySpark)
│   └── silver_to_gold_analytics.py      # Silver → Gold aggregations (PySpark)
├── iam_permission/
│   ├── yt-data-pipeline-glue-access.json    # Glue IAM policy
│   ├── yt-data-pipeline-lambda-access.json  # Lambda IAM policy
│   └── yt-data-pipeline-sfn-access.json     # Step Functions IAM policy
├── lambdas/
│   ├── json_to_parquet/
│   │   └── lambda_function.py     # JSON reference data → Silver Parquet
│   └── youtube_api_integstion/
│       └── lambda_function.py     # YouTube API ingestion → Bronze
├── scripts/
│   └── aws_copy.sh                # Upload Kaggle data to Bronze S3
├── step_functions/
│   └── pipeline_orchestation.json # Step Functions state machine definition
├── YouTube Trending Data Pipeline.png
└── README.md
```

---

## Data Flow

### Bronze Layer (Raw Data)
- YouTube API Lambda fetches trending videos for each region → writes raw JSON to S3
- Kaggle CSVs uploaded via `aws_copy.sh` → stored under `region=xx/` partitions
- Glue Crawler catalogs the Bronze bucket into `yt_pipeline_bronze`

### Silver Layer (Cleansed Data)
- **Glue Job** (`bronze_to_silver`): reads only `.csv` files per region (avoiding JSON/CSV conflicts), enforces schema, drops corrupt rows, deduplicates, parses dates, computes `like_ratio` and `engagement_rate`, writes Parquet partitioned by region
- **Lambda** (`yt-data-json-to-parquet`): converts category reference JSON → Parquet, registers in Glue Catalog as `clean_reference_data`

### Data Quality Gate
Lambda runs 9 checks on Silver before Gold is allowed to proceed:
1. Row count ≥ 100
2. `video_id` null% = 0
3. `title` null% ≤ 5%
4. `channel_title` null% ≤ 5%
5. `views` null% = 0
6. `region` null% = 0
7. Schema — all expected columns present
8. Value range — no negative or extreme views
9. Freshness — data processed within last 48 hours

On failure → SNS alert fired, Gold aggregation is blocked.

### Gold Layer (Business Aggregations)
- **`trending_analytics`** — daily view/like/engagement summaries per region
- **`channel_analytics`** — channel performance ranked within each region
- **`category_analytics`** — category view share % per region per day

---

## Gold Layer Output Tables

### `trending_analytics`
| Column | Description |
|---|---|
| `region` | Region code |
| `trending_date_parsed` | Date |
| `total_videos` | Videos trending that day |
| `total_views` | Sum of all views |
| `avg_engagement_rate` | Average engagement % |
| `max_views` | Single video peak views |
| `unique_channels` | Distinct channels trending |

### `channel_analytics`
| Column | Description |
|---|---|
| `channel_title` | Channel name |
| `region` | Region |
| `total_views` | Cumulative views |
| `times_trending` | Total days on trending |
| `rank_in_region` | Rank by views within region |
| `avg_engagement_rate` | Engagement % |

### `category_analytics`
| Column | Description |
|---|---|
| `category_name` | Category (e.g. Music, Gaming) |
| `region` | Region |
| `trending_date_parsed` | Date |
| `view_share_pct` | % of that day's total views |
| `unique_channels` | Distinct channels in category |

---

## AWS Infrastructure Setup

### S3 Buckets (create 4)
```bash
aws s3 mb s3://yt-data-pipeline-bronze-us-east-2
aws s3 mb s3://yt-data-pipeline-silver-us-east-2
aws s3 mb s3://yt-data-pipeline-gold-us-east-2
aws s3 mb s3://yt-data-pipeline-script-us-east-2

# Create Athena results folder inside scripts bucket
aws s3api put-object --bucket yt-data-pipeline-script-us-east-2 --key athena-results/
```

### Glue Databases (create 3)
```bash
aws glue create-database --database-input '{"Name": "yt_pipeline_bronze"}'
aws glue create-database --database-input '{"Name": "yt_pipeline_silver"}'
aws glue create-database --database-input '{"Name": "yt_pipeline_gold"}'
```

### SNS Topic
```bash
aws sns create-topic --name yt-data-pipeline-alerts
aws sns subscribe \
  --topic-arn arn:aws:sns:us-east-2:<ACCOUNT_ID>:yt-data-pipeline-alerts \
  --protocol email \
  --notification-endpoint <your-email>
```

### IAM Roles (create 3)
Create one role per service and attach the corresponding policy from `iam_permission/`:

| Role | Trusted Service | Policy File | Also Attach |
|---|---|---|---|
| `yt-data-pipeline-lambda` | Lambda | `yt-data-pipeline-lambda-access.json` | `AWSLambdaBasicExecutionRole` |
| `yt-data-pipeline-glue` | Glue | `yt-data-pipeline-glue-access.json` | `AWSGlueServiceRole` |
| `yt-data-pipeline-sfn` | Step Functions | `yt-data-pipeline-sfn-access.json` | — |

---

## Configuration

### Lambda Environment Variables

#### `yt-data-pipeline-youtube-api-ingestion`
| Variable | Value |
|---|---|
| `YOUTUBE_API_KEY` | Your Google API key |
| `S3_BUCKET_BRONZE` | `yt-data-pipeline-bronze-us-east-2` |
| `YOUTUBE_REGIONS` | `US,GB,CA,DE,FR,IN,JP,KR,MX,RU` |
| `SNS_ALERT_TOPIC_ARN` | `arn:aws:sns:us-east-2:<ACCOUNT_ID>:yt-data-pipeline-alerts` |

#### `yt-data-json-to-parquet`
| Variable | Value |
|---|---|
| `S3_BUCKET_SILVER` | `yt-data-pipeline-silver-us-east-2` |
| `GLUE_DB_SILVER` | `yt_pipeline_silver` |
| `GLUE_TABLE_REFERENCE` | `clean_reference_data` |
| `SNS_ALERT_TOPIC_ARN` | `arn:aws:sns:us-east-2:<ACCOUNT_ID>:yt-data-pipeline-alerts` |

#### `yt-data-pipeline-data-quality`
| Variable | Value |
|---|---|
| `S3_BUCKET_SILVER` | `yt-data-pipeline-silver-us-east-2` |
| `GLUE_DB_SILVER` | `yt_pipeline_silver` |
| `ATHENA_RESULTS_PATH` | `s3://yt-data-pipeline-script-us-east-2/athena-results/` |
| `SNS_ALERT_TOPIC_ARN` | `arn:aws:sns:us-east-2:<ACCOUNT_ID>:yt-data-pipeline-alerts` |
| `DQ_MIN_ROW_COUNT` | `100` |
| `DQ_MAX_NULL_PERCENT` | `5.0` |

### Glue Job Parameters

#### `bronze_to_silver`
| Parameter | Value |
|---|---|
| `--bronze_bucket` | `yt-data-pipeline-bronze-us-east-2` |
| `--bronze_database` | `yt_pipeline_bronze` |
| `--bronze_table` | `raw_statistics` |
| `--silver_bucket` | `yt-data-pipeline-silver-us-east-2` |
| `--silver_database` | `yt_pipeline_silver` |
| `--silver_table` | `clean_statistics` |

#### `Silver_to_Gold`
| Parameter | Value |
|---|---|
| `--silver_database` | `yt_pipeline_silver` |
| `--gold_bucket` | `yt-data-pipeline-gold-us-east-2` |
| `--gold_database` | `yt_pipeline_gold` |

---

## Deployment

### 1. Upload Kaggle data to Bronze
```bash
cd data
bash ../scripts/aws_copy.sh
```

### 2. Upload Glue scripts to S3
```bash
aws s3 cp glue_jobs/bronze_to_silver_statistics.py \
  s3://yt-data-pipeline-script-us-east-2/glue_jobs/

aws s3 cp glue_jobs/silver_to_gold_analytics.py \
  s3://yt-data-pipeline-script-us-east-2/glue_jobs/
```

### 3. Deploy Lambda functions
```bash
# Ingestion Lambda
cd lambdas/youtube_api_integstion
zip -r function.zip lambda_function.py
aws lambda create-function \
  --function-name yt-data-pipeline-youtube-api-ingestion \
  --runtime python3.11 \
  --handler lambda_function.lambda_handler \
  --zip-file fileb://function.zip \
  --role <lambda-role-arn> \
  --timeout 900 \
  --memory-size 512

# JSON to Parquet Lambda
cd ../json_to_parquet
zip -r function.zip lambda_function.py
aws lambda create-function \
  --function-name yt-data-json-to-parquet \
  --runtime python3.11 \
  --handler lambda_function.lambda_handler \
  --zip-file fileb://function.zip \
  --role <lambda-role-arn> \
  --timeout 300 \
  --memory-size 512

# Data Quality Lambda
cd ../../data_quality
zip -r function.zip dq_lambda.py
aws lambda create-function \
  --function-name yt-data-pipeline-data-quality \
  --runtime python3.11 \
  --handler dq_lambda.lambda_handler \
  --zip-file fileb://function.zip \
  --role <lambda-role-arn> \
  --timeout 300 \
  --memory-size 512
```

> **Note**: `awswrangler` and `pandas` must be added as a Lambda Layer. Use the [publicly available AWS Wrangler layer](https://aws-sdk-pandas.readthedocs.io/en/stable/layers.html) for your region.

### 4. Create Glue jobs
```bash
# Bronze → Silver
aws glue create-job \
  --name bronze_to_silver \
  --role <glue-role-arn> \
  --command '{"Name":"glueetl","ScriptLocation":"s3://yt-data-pipeline-script-us-east-2/glue_jobs/bronze_to_silver_statistics.py"}' \
  --glue-version "4.0" \
  --number-of-workers 2 \
  --worker-type G.1X \
  --default-arguments '{"--enable-continuous-cloudwatch-log":"true"}'

# Silver → Gold
aws glue create-job \
  --name Silver_to_Gold \
  --role <glue-role-arn> \
  --command '{"Name":"glueetl","ScriptLocation":"s3://yt-data-pipeline-script-us-east-2/glue_jobs/silver_to_gold_analytics.py"}' \
  --glue-version "4.0" \
  --number-of-workers 2 \
  --worker-type G.1X \
  --default-arguments '{"--enable-continuous-cloudwatch-log":"true"}'
```

### 5. Deploy Step Functions state machine
```bash
aws stepfunctions create-state-machine \
  --name yt-data-pipeline \
  --definition file://step_functions/pipeline_orchestation.json \
  --role-arn <sfn-role-arn>
```

---

## Running the Pipeline

### Full Automated Run
```bash
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:us-east-2:<ACCOUNT_ID>:stateMachine:yt-data-pipeline
```

### Pipeline Execution Order
```
1. IngestFromYouTubeAPI     → YouTube API → Bronze S3
2. WaitForS3Consistency     → 10 second pause
3. ProcessInParallel        → Two branches run simultaneously:
   ├── TransformReferenceData  (Lambda: JSON → Silver Parquet)
   └── RunBronzeToSilverGlueJob (Glue: CSV → Silver Parquet)
4. RunDataQualityChecks     → 9-point validation (blocks on failure)
5. EvaluateDataQuality      → Pass → Gold | Fail → SNS alert
6. RunSilverToGoldGlueJob   → 3 Gold tables written
7. NotifySuccess            → SNS success email
```

Each step includes retry logic with exponential backoff. Failures fire SNS alerts with full error details.

---

## Monitoring and Alerting

| Tool | What to check |
|---|---|
| **Step Functions Console** | Visual execution graph, step-level pass/fail |
| **CloudWatch Logs** | `/aws/lambda/` and `/aws-glue/jobs/output` for detailed logs |
| **SNS Email** | Success and failure notifications with error details |
| **Athena** | Query Gold tables directly for spot-checks |

```sql
-- Top 10 trending channels in the US
SELECT channel_title, total_views, times_trending, rank_in_region
FROM yt_pipeline_gold.channel_analytics
WHERE region = 'us'
ORDER BY total_views DESC
LIMIT 10;

-- Daily engagement trend for GB
SELECT trending_date_parsed, avg_engagement_rate, total_videos
FROM yt_pipeline_gold.trending_analytics
WHERE region = 'gb'
ORDER BY trending_date_parsed DESC;
```

---

## Supported Regions

| Code | Country        | Rows (Silver) |
|------|----------------|---------------|
| US   | United States  | 40,899 |
| CA   | Canada         | 40,881 |
| DE   | Germany        | 40,840 |
| MX   | Mexico         | 40,073 |
| FR   | France         | 40,724 |
| RU   | Russia         | 40,322 |
| GB   | United Kingdom | 38,742 |
| IN   | India          | 32,458 |
| KR   | South Korea    | 31,942 |
| JP   | Japan          | 14,543 |

---

## Data Sources

- **YouTube Data API v3** — live trending video data (primary, requires Google API key)
- **Kaggle YouTube Trending Dataset** — 375K+ rows of historical trending data across 10 regions used for backfill
