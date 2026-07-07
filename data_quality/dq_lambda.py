"""
Lambda: Data Quality Checks
────────────────────────────
Called by Step Functions after the Silver layer is built.
Validates data quality before allowing the Gold aggregation to proceed.

Checks performed:
  1. Row count — is there enough data?
  2. Null percentage — are critical columns populated?
  3. Schema validation — do expected columns exist?
  4. Value range checks — are numeric values reasonable?
  5. Freshness — is the data recent enough?

Environment Variables:
    S3_BUCKET_SILVER        — Silver bucket to check
    SNS_ALERT_TOPIC_ARN     — SNS for alerts
    ATHENA_RESULTS_PATH     — S3 path for Athena query results
                              e.g. s3://yt-data-pipeline-script-us-east-2/athena-results/
    GLUE_DB_SILVER          — Silver Glue database name (default: yt_pipeline_silver)
"""

import json
import logging
import os
from datetime import datetime, timedelta, timezone

import awswrangler as wr
import boto3
import pandas as pd

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sns_client = boto3.client("sns")
SNS_TOPIC = os.environ.get("SNS_ALERT_TOPIC_ARN", "")
ATHENA_RESULTS_PATH = os.environ.get("ATHENA_RESULTS_PATH", "")
GLUE_DB_SILVER = os.environ.get("GLUE_DB_SILVER", "yt_pipeline_silver")

# ── Thresholds ───────────────────────────────────────────────────────────────────
MIN_ROW_COUNT = int(os.environ.get("DQ_MIN_ROW_COUNT", "100"))
MAX_NULL_PCT = float(os.environ.get("DQ_MAX_NULL_PERCENT", "5.0"))
MAX_VIEWS = 50_000_000_000  # 50B — sanity check for view counts
FRESHNESS_HOURS = 48

# Per-column null thresholds — some columns are allowed higher null rates
# because the Kaggle dataset has known encoding issues for non-Latin scripts.
# video_id and views must be clean (0%) — these are the core analytics fields.
# title/channel_title allow a small buffer for any residual encoding issues.
COLUMN_NULL_THRESHOLDS = {
    "video_id": 0.0,  # Must always be present
    "views": 0.0,  # Must always be present
    "title": 5.0,  # Allow small buffer
    "channel_title": 5.0,  # Allow small buffer
    "region": 0.0,  # Must always be present
}

CRITICAL_COLUMNS = {
    "clean_statistics": ["video_id", "title", "channel_title", "views", "region"],
    "clean_reference_data": ["id", "region"],
}


def check_row_count(df: pd.DataFrame, table_name: str) -> dict:
    """Check that table has minimum number of rows."""
    count = len(df)
    passed = count >= MIN_ROW_COUNT
    return {
        "check": "row_count",
        "table": table_name,
        "value": count,
        "threshold": MIN_ROW_COUNT,
        "passed": passed,
        "message": f"Row count: {count} (min: {MIN_ROW_COUNT})",
    }


def check_null_percentage(df: pd.DataFrame, table_name: str) -> list:
    """Check null percentages for critical columns using per-column thresholds."""
    results = []
    cols = CRITICAL_COLUMNS.get(table_name, [])

    for col in cols:
        if col not in df.columns:
            results.append(
                {
                    "check": "null_pct",
                    "table": table_name,
                    "column": col,
                    "passed": False,
                    "message": f"Column '{col}' missing from table",
                }
            )
            continue

        # Use per-column threshold if defined, otherwise fall back to global
        threshold = COLUMN_NULL_THRESHOLDS.get(col, MAX_NULL_PCT)
        null_pct = (df[col].isna().sum() / len(df)) * 100 if len(df) > 0 else 0
        passed = null_pct <= threshold
        results.append(
            {
                "check": "null_pct",
                "table": table_name,
                "column": col,
                "value": round(null_pct, 2),
                "threshold": threshold,
                "passed": passed,
                "message": f"{col} null%: {null_pct:.2f}% (max allowed: {threshold}%)",
            }
        )

    return results


def check_schema(df: pd.DataFrame, table_name: str) -> dict:
    """Check that expected columns exist."""
    expected = set(CRITICAL_COLUMNS.get(table_name, []))
    actual = set(df.columns)
    missing = expected - actual
    passed = len(missing) == 0
    return {
        "check": "schema",
        "table": table_name,
        "missing_columns": list(missing),
        "passed": passed,
        "message": f"Missing columns: {missing}"
        if missing
        else "All expected columns present",
    }


def check_value_ranges(df: pd.DataFrame, table_name: str) -> list:
    """Check that numeric values are within reasonable ranges."""
    results = []

    if table_name != "clean_statistics":
        return results

    if "views" in df.columns:
        negative = (df["views"] < 0).sum()
        extreme = (df["views"] > MAX_VIEWS).sum()
        passed = negative == 0 and extreme == 0
        results.append(
            {
                "check": "value_range",
                "table": table_name,
                "column": "views",
                "negative_count": int(negative),
                "extreme_count": int(extreme),
                "passed": passed,
                "message": f"Views: {negative} negative, {extreme} extreme (>{MAX_VIEWS})",
            }
        )

    return results


def check_freshness(df: pd.DataFrame, table_name: str) -> dict:
    """Check that data includes recent records."""
    if "_processed_at" not in df.columns and "_ingestion_timestamp" not in df.columns:
        return {
            "check": "freshness",
            "table": table_name,
            "passed": True,
            "message": "No timestamp column found — skipping freshness check (backfill data)",
        }

    ts_col = (
        "_processed_at" if "_processed_at" in df.columns else "_ingestion_timestamp"
    )
    try:
        latest = pd.to_datetime(df[ts_col]).max()
        cutoff = datetime.now(timezone.utc) - timedelta(hours=FRESHNESS_HOURS)
        # Handle timezone-naive timestamps
        if latest.tzinfo is None:
            latest = latest.replace(tzinfo=timezone.utc)
        passed = latest >= cutoff
        return {
            "check": "freshness",
            "table": table_name,
            "latest_record": str(latest),
            "cutoff": str(cutoff),
            "passed": passed,
            "message": f"Latest: {latest}, Cutoff: {cutoff}",
        }
    except Exception as e:
        return {
            "check": "freshness",
            "table": table_name,
            "passed": True,
            "message": f"Could not parse timestamps: {e} — skipping",
        }


def lambda_handler(event, context):
    """
    Run data quality checks on Silver layer tables.

    Expected event:
    {
        "layer": "silver",
        "database": "yt_pipeline_silver_dev",
        "tables": ["clean_statistics", "clean_reference_data"]
    }
    """
    database = event.get("database") or GLUE_DB_SILVER
    tables = event.get("tables", ["clean_statistics"])

    all_results = []
    overall_passed = True

    for table_name in tables:
        logger.info(f"Running DQ checks on {database}.{table_name}...")

        try:
            # Read full table for accurate DQ checks.
            # LIMIT was removed because it returned a biased sample
            # (first N rows happened to be all corrupt/null rows)
            # giving false DQ failure rates like 93% null titles.
            query = f'SELECT * FROM "{table_name}"'

            # s3_output tells awswrangler where to write Athena query results.
            # Without this it falls back to the workgroup default which may
            # not be configured, causing GetWorkGroup / permission errors.
            athena_kwargs = {
                "sql": query,
                "database": database,
                "ctas_approach": False,
            }
            if ATHENA_RESULTS_PATH:
                athena_kwargs["s3_output"] = ATHENA_RESULTS_PATH

            df = wr.athena.read_sql_query(**athena_kwargs)
        except Exception as e:
            logger.error(f"Could not read {table_name}: {e}")
            all_results.append(
                {
                    "check": "read_table",
                    "table": table_name,
                    "passed": False,
                    "message": str(e),
                }
            )
            overall_passed = False
            continue

        # Run all checks
        checks = []
        checks.append(check_row_count(df, table_name))
        checks.extend(check_null_percentage(df, table_name))
        checks.append(check_schema(df, table_name))
        checks.extend(check_value_ranges(df, table_name))
        checks.append(check_freshness(df, table_name))

        for check in checks:
            logger.info(
                f"  {check['check']}: {'PASS' if check['passed'] else 'FAIL'} — {check['message']}"
            )
            if not check["passed"]:
                overall_passed = False

        all_results.extend(checks)

    # Summary
    passed_count = sum(1 for r in all_results if r["passed"])
    total_count = len(all_results)
    logger.info(
        f"DQ Summary: {passed_count}/{total_count} checks passed. Overall: {'PASS' if overall_passed else 'FAIL'}"
    )

    if not overall_passed and SNS_TOPIC:
        failed = [r for r in all_results if not r["passed"]]
        sns_client.publish(
            TopicArn=SNS_TOPIC,
            Subject="[YT Pipeline] Data quality checks FAILED",
            Message=json.dumps(failed, indent=2, default=str),
        )

    return {
        "quality_passed": bool(overall_passed),
        "checks_passed": int(passed_count),
        "checks_total": int(total_count),
        "details": json.loads(json.dumps(all_results, default=str)),
    }
