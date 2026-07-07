# YouTube Trending Medallion Pipeline

A serverless AWS data engineering project that ingests YouTube trending data across 10 regions, cleans and enriches it through a Bronze / Silver / Gold medallion flow, validates the curated data with automated quality checks, and produces Athena-ready analytics tables.

## Overview

This project combines live YouTube Data API ingestion with a historical regional trending dataset to build a production-style analytics pipeline.

- Bronze layer: raw JSON and CSV landing zone in S3
- Silver layer: schema enforcement, cleansing, deduplication, and Parquet conversion
- Gold layer: business aggregations for trending, channel, and category analysis
- Orchestration: AWS Step Functions with retries, parallel work, and failure notifications

The implementation is intentionally public-friendly: raw data files and account-specific deployment values are excluded from the repository, and the configuration files use placeholders instead of private identifiers.

## What It Does

- Ingests current trending videos for `US, GB, CA, DE, FR, IN, JP, KR, MX, RU`
- Stores raw responses in S3 with region/date/hour partitioning
- Converts category reference JSON into a cleansed Silver reference table
- Runs a data quality gate before Gold processing can continue
- Builds three Gold tables for downstream querying and visualization

## Architecture

```mermaid
flowchart TD
    A[YouTube API / Historical CSVs] --> B[Bronze S3]
    B --> C[Glue: Bronze to Silver]
    B --> D[Lambda: JSON Reference to Parquet]
    C --> E[Silver S3]
    D --> E
    E --> F[Lambda DQ Checks]
    F -->|pass| G[Glue: Silver to Gold]
    G --> H[Gold S3]
    H --> I[Athena / QuickSight]
```

## Key Components

### Ingestion Lambda

The ingestion Lambda calls the YouTube Data API for each configured region and writes the raw API payloads to the Bronze bucket. It also captures category reference data for later enrichment.

### Bronze to Silver Glue Job

The Bronze to Silver Glue job reads the regional CSV files, enforces the expected schema, removes corrupt and duplicate records, computes `like_ratio` and `engagement_rate`, and writes clean Parquet partitions to Silver.

### Silver to Gold Glue Job

The Gold Glue job joins the cleaned statistics with category names and produces three aggregate outputs:

- `trending_analytics`
- `channel_analytics`
- `category_analytics`

### Data Quality Lambda

The data quality Lambda validates row counts, null rates, schema completeness, value ranges, and freshness before Gold processing is allowed to proceed.

## Project Results

From the current implementation and sample run metrics:

| Layer | Result |
|---|---:|
| Bronze rows ingested | 375,942 |
| Silver rows after cleansing | 361,424 |
| DQ checks passed | 9 / 9 |
| `trending_analytics` rows | 1,967 |
| `channel_analytics` rows | 45,601 |
| `category_analytics` rows | 26,681 |

## Repository Structure

```text
├── data/                          # Local source files for development only
├── data_quality/
│   └── dq_lambda.py               # Data quality gate Lambda
├── glue_jobs/
│   ├── bronze_to_silver_statistics.py
│   └── silver_to_gold_analytics.py
├── iam_permission/
│   ├── yt-data-pipeline-glue-access.json
│   ├── yt-data-pipeline-lambda-access.json
│   └── yt-data-pipeline-sfn-access.json
├── lambdas/
│   ├── json_to_parquet/
│   │   └── lambda_function.py
│   └── youtube_api_integstion/
│       └── lambda_function.py
├── scripts/
│   ├── aws_copy.sh
│   └── information.md             # Placeholder deployment values
├── step_functions/
│   └── pipeline_orchestation.json
└── YouTube Trending Data Pipeline.png
```

## Public Release Notes

- Raw CSV and JSON source files are ignored for publication.
- Account-specific bucket names, ARNs, and API identifiers are replaced with placeholders in the public-facing config files.
- Replace the placeholders in `scripts/information.md` before deploying in your own AWS account.

## Deployment Checklist

1. Create S3 buckets for Bronze, Silver, Gold, and scripts/artifacts.
2. Create Glue databases for Bronze, Silver, and Gold.
3. Create the IAM roles for Lambda, Glue, and Step Functions.
4. Replace the placeholder values in the configuration files.
5. Upload the Glue scripts and Lambda packages.
6. Create the Step Functions state machine and schedule it with EventBridge.

## Suggested GitHub Release Tag

`v1.0.0`

## Suggested Repository Name

`youtube-trending-medallion-pipeline`
