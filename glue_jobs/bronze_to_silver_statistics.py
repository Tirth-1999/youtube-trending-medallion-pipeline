"""
Glue Job: Bronze → Silver (Statistics Data)
────────────────────────────────────────────
Reads raw CSV/JSON statistics from the Bronze layer,
applies schema enforcement, data cleansing, deduplication,
and writes clean Parquet to the Silver layer.

Job Parameters:
    --JOB_NAME                   — Glue job name (auto-set)
    --bronze_database            — Bronze Glue catalog database
    --bronze_table               — Bronze statistics table
    --bronze_bucket              — Bronze S3 bucket name
    --silver_bucket              — Silver S3 bucket name
    --silver_database            — Silver Glue catalog database
    --silver_table               — Silver statistics table
"""

import logging
import sys
from datetime import datetime

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, TimestampType

# ── Logging ───────────────────────────────────────────────────────────────────
# Use Python's standard logging — this is what actually shows up in CloudWatch.
# glueContext.get_logger() writes to an internal Glue log that is hard to find.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger(__name__)


def info(msg):
    """Single call logs to both CloudWatch (Python logging) and Glue internal log."""
    log.info(msg)


def warn(msg):
    log.warning(msg)


# ── Job Setup ─────────────────────────────────────────────────────────────────
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "bronze_database",
        "bronze_table",
        "bronze_bucket",
        "silver_bucket",
        "silver_database",
        "silver_table",
    ],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ── Config ────────────────────────────────────────────────────────────────────
BRONZE_BUCKET = args["bronze_bucket"]
BRONZE_DB = args["bronze_database"]
BRONZE_TABLE = args["bronze_table"]
SILVER_BUCKET = args["silver_bucket"]
SILVER_DB = args["silver_database"]
SILVER_TABLE = args["silver_table"]
BRONZE_PATH = f"s3://{BRONZE_BUCKET}/youtube/raw_statistics/"
SILVER_PATH = f"s3://{SILVER_BUCKET}/youtube/statistics/"

info("=" * 60)
info("JOB START: bronze_to_silver_statistics")
info(f"  Bronze bucket : {BRONZE_BUCKET}")
info(f"  Bronze path   : {BRONZE_PATH}")
info(f"  Silver bucket : {SILVER_BUCKET}")
info(f"  Silver path   : {SILVER_PATH}")
info(f"  Silver catalog: {SILVER_DB}.{SILVER_TABLE}")
info("=" * 60)


# ── Step 1: Check & Read from Bronze ─────────────────────────────────────────
info("STEP 1: Scanning Bronze S3 for CSV files per region...")

REGIONS = ["ca", "de", "fr", "gb", "in", "jp", "kr", "mx", "ru", "us"]
s3 = boto3.client("s3")


def region_has_csv(bucket: str, prefix: str) -> bool:
    """Return True if at least one file exists under the given S3 prefix."""
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


read_opts = (
    spark.read.option("header", "true")
    .option("encoding", "UTF-8")
    .option("mode", "PERMISSIVE")
    .option("multiLine", "true")
    .option("quote", '"')
    .option("escape", '"')
    .option("ignoreLeadingWhiteSpace", "true")
    .option("ignoreTrailingWhiteSpace", "true")
)

region_dfs = []
regions_loaded = []
regions_skipped = []

for r in REGIONS:
    s3_prefix = f"youtube/raw_statistics/region={r}/"
    region_path = f"s3://{BRONZE_BUCKET}/{s3_prefix}"

    # ── Check existence first — no Spark work if file is missing ──────────
    if not region_has_csv(BRONZE_BUCKET, s3_prefix):
        info(
            f"  [{r.upper()}] SKIPPED — no file found at s3://{BRONZE_BUCKET}/{s3_prefix}"
        )
        regions_skipped.append(r)
        continue

    # ── File exists — safe to read ───────────────────────────────────────
    # List only .csv files explicitly — the folder may also contain
    # JSON files from the live ingestion Lambda running alongside the
    # Kaggle CSVs. Reading both causes column misalignment and null rows.
    try:
        resp = s3.list_objects_v2(Bucket=BRONZE_BUCKET, Prefix=s3_prefix)
        csv_keys = [
            f"s3://{BRONZE_BUCKET}/{obj['Key']}"
            for obj in resp.get("Contents", [])
            if obj["Key"].endswith(".csv")
        ]
        if not csv_keys:
            info(
                f"  [{r.upper()}] No .csv files in folder (only non-CSV files) — skipping"
            )
            regions_skipped.append(r)
            continue
        info(f"  [{r.upper()}] Found {len(csv_keys)} CSV file(s): {csv_keys}")
        region_df = read_opts.csv(csv_keys)
        row_count = region_df.count()

        # Log corrupt rows from PERMISSIVE mode
        if "_corrupt_record" in region_df.columns:
            bad = region_df.filter(F.col("_corrupt_record").isNotNull()).count()
            if bad > 0:
                warn(
                    f"  [{r.upper()}] {bad} corrupt/unreadable rows skipped (encoding issue)"
                )
            region_df = region_df.drop("_corrupt_record")

        # Replace region column from CSV with authoritative folder value
        if "region" in region_df.columns:
            region_df = region_df.drop("region")
        region_df = region_df.withColumn("region", F.lit(r))

        region_dfs.append(region_df)
        regions_loaded.append(r)
        info(f"  [{r.upper()}] LOADED — {row_count:,} rows from {region_path}")

    except Exception as e:
        warn(f"  [{r.upper()}] FAILED — unexpected read error: {e}")
        regions_skipped.append(r)

info(f"  Regions loaded  : {[r.upper() for r in regions_loaded]}")
info(f"  Regions skipped : {[r.upper() for r in regions_skipped]}")

if not region_dfs:
    info("No CSV files found in any region. Nothing to process. Exiting.")
    job.commit()
    sys.exit(0)

# Union all regions
df = region_dfs[0]
for rdf in region_dfs[1:]:
    df = df.unionByName(rdf, allowMissingColumns=True)

if "_corrupt_record" in df.columns:
    df = df.drop("_corrupt_record")

initial_count = df.count()
info(f"  Total rows after union: {initial_count:,}")

if initial_count == 0:
    info("No rows to process after union. Exiting.")
    job.commit()
    sys.exit(0)


# ── Step 2: Schema Enforcement ────────────────────────────────────────────────
info("STEP 2: Enforcing schema...")

columns = set(df.columns)
info(f"  Columns detected: {sorted(columns)}")

if "snippet.title" in columns or "snippet__title" in columns:
    info("  Format detected: YouTube API JSON — flattening nested columns...")
    df = df.select(
        F.col("id").alias("video_id"),
        F.lit(datetime.utcnow().strftime("%y.%d.%m")).alias("trending_date"),
        F.col("`snippet.title`").alias("title")
        if "snippet.title" in columns
        else F.col("snippet__title").alias("title"),
        F.col("`snippet.channelTitle`").alias("channel_title")
        if "snippet.channelTitle" in columns
        else F.col("snippet__channelTitle").alias("channel_title"),
        F.col("`snippet.categoryId`").cast(LongType()).alias("category_id")
        if "snippet.categoryId" in columns
        else F.col("snippet__categoryId").cast(LongType()).alias("category_id"),
        F.col("`snippet.publishedAt`").alias("publish_time")
        if "snippet.publishedAt" in columns
        else F.col("snippet__publishedAt").alias("publish_time"),
        F.col("`snippet.tags`").alias("tags")
        if "snippet.tags" in columns
        else F.lit(None).cast(StringType()).alias("tags"),
        F.col("`statistics.viewCount`").cast(LongType()).alias("views")
        if "statistics.viewCount" in columns
        else F.col("statistics__viewCount").cast(LongType()).alias("views"),
        F.col("`statistics.likeCount`").cast(LongType()).alias("likes")
        if "statistics.likeCount" in columns
        else F.col("statistics__likeCount").cast(LongType()).alias("likes"),
        F.col("`statistics.dislikeCount`").cast(LongType()).alias("dislikes")
        if "statistics.dislikeCount" in columns
        else F.lit(0).cast(LongType()).alias("dislikes"),
        F.col("`statistics.commentCount`").cast(LongType()).alias("comment_count")
        if "statistics.commentCount" in columns
        else F.col("statistics__commentCount").cast(LongType()).alias("comment_count"),
        F.col("`snippet.thumbnails.default.url`").alias("thumbnail_link")
        if "snippet.thumbnails.default.url" in columns
        else F.lit(None).cast(StringType()).alias("thumbnail_link"),
        F.lit(False).alias("comments_disabled"),
        F.lit(False).alias("ratings_disabled"),
        F.lit(False).alias("video_error_or_removed"),
        F.col("`snippet.description`").alias("description")
        if "snippet.description" in columns
        else F.col("snippet__description").alias("description"),
        F.col("region"),
    )
else:
    info("  Format detected: Kaggle CSV — casting column types...")
    df = df.select(
        F.col("video_id").cast(StringType()),
        F.col("trending_date").cast(StringType()),
        F.col("title").cast(StringType()),
        F.col("channel_title").cast(StringType()),
        F.col("category_id").cast(LongType()),
        F.col("publish_time").cast(StringType()),
        F.col("tags").cast(StringType()),
        F.col("views").cast(LongType()),
        F.col("likes").cast(LongType()),
        F.col("dislikes").cast(LongType()),
        F.col("comment_count").cast(LongType()),
        F.col("thumbnail_link").cast(StringType()),
        F.col("comments_disabled").cast(BooleanType()),
        F.col("ratings_disabled").cast(BooleanType()),
        F.col("video_error_or_removed").cast(BooleanType()),
        F.col("description").cast(StringType()),
        F.col("region").cast(StringType()),
    )

# Drop any junk columns that are not part of the expected schema.
# The '{' column seen in logs is a corrupt row fragment that Spark
# promoted to a column name when multiLine CSV parsing partially failed.
expected_cols = {
    "video_id",
    "trending_date",
    "title",
    "channel_title",
    "category_id",
    "publish_time",
    "tags",
    "views",
    "likes",
    "dislikes",
    "comment_count",
    "thumbnail_link",
    "comments_disabled",
    "ratings_disabled",
    "video_error_or_removed",
    "description",
    "region",
}
junk_cols = [c for c in df.columns if c not in expected_cols]
if junk_cols:
    warn(f"  Dropping {len(junk_cols)} unexpected column(s): {junk_cols}")
    df = df.drop(*junk_cols)
info(f"  Schema enforced. Columns now: {df.columns}")


# ── Step 3: Data Cleansing ────────────────────────────────────────────
info("STEP 3: Cleansing data...")

# ── 3a. Inspect corrupt rows BEFORE dropping ────────────────────────────
null_video_df = df.filter(F.col("video_id").isNull())
null_video_count = null_video_df.count()
if null_video_count > 0:
    warn(f"  {null_video_count:,} rows have null video_id — breakdown by region:")
    null_video_df.groupBy("region").count().orderBy("region").show(truncate=False)
    warn("  Sample of corrupt rows (first 3):")
    null_video_df.select("region", "trending_date", "title", "views").show(
        3, truncate=80
    )
df = df.filter(F.col("video_id").isNotNull())
info(
    f"  Removed {null_video_count:,} rows with null video_id. Remaining: {df.count():,}"
)

# ── 3a2. Also drop rows where title OR channel_title is null ────────────
# These rows have a valid video_id but all other fields are corrupt/empty
# (typically from non-UTF-8 encoded files like RUvideos.csv where the
# encoding corruption garbles every field except the first column).
before_title_drop = df.count()
null_title_df = df.filter(F.col("title").isNull() | F.col("channel_title").isNull())
null_title_count = null_title_df.count()
if null_title_count > 0:
    warn(
        f"  {null_title_count:,} rows have null title or channel_title — breakdown by region:"
    )
    null_title_df.groupBy("region").count().orderBy("region").show(truncate=False)
    warn("  Sample of these rows (first 3):")
    null_title_df.select("region", "video_id", "trending_date", "views").show(
        3, truncate=80
    )
df = df.filter(F.col("title").isNotNull() & F.col("channel_title").isNotNull())
after_title_drop = df.count()
info(
    f"  Removed {before_title_drop - after_title_drop:,} rows with null title/channel_title. Remaining: {after_title_drop:,}"
)

# ── 3b. Standardise region to lowercase ────────────────────────────────
df = df.withColumn("region", F.lower(F.trim(F.col("region"))))

# ── 3c. Parse trending_date ─────────────────────────────────────────────
df = df.withColumn(
    "trending_date_parsed",
    F.when(
        F.col("trending_date").rlike(r"^\d{2}\.\d{2}\.\d{2}$"),
        F.to_date(F.col("trending_date"), "yy.dd.MM"),
    ).otherwise(F.to_date(F.col("trending_date"))),
)

# Warn if date parsing failed for any rows — those rows will have null
# trending_date_parsed which makes dedup unreliable
unparsed_dates = df.filter(F.col("trending_date_parsed").isNull()).count()
if unparsed_dates > 0:
    warn(
        f"  {unparsed_dates:,} rows could not parse trending_date — will use 1900-01-01 as fallback"
    )
    df = df.withColumn(
        "trending_date_parsed",
        F.coalesce(F.col("trending_date_parsed"), F.lit("1900-01-01").cast("date")),
    )
else:
    info("  All trending_date values parsed successfully")

# ── 3d. Fill nulls in numeric columns ──────────────────────────────────
for col_name in ["views", "likes", "dislikes", "comment_count"]:
    df = df.withColumn(col_name, F.coalesce(F.col(col_name), F.lit(0)))

# ── 3e. Derived metrics ──────────────────────────────────────────────────
df = df.withColumn(
    "like_ratio",
    F.when(
        F.col("views") > 0, F.round(F.col("likes") / F.col("views") * 100, 4)
    ).otherwise(0.0),
)
df = df.withColumn(
    "engagement_rate",
    F.when(
        F.col("views") > 0,
        F.round(
            (F.col("likes") + F.col("dislikes") + F.col("comment_count"))
            / F.col("views")
            * 100,
            4,
        ),
    ).otherwise(0.0),
)
df = df.withColumn("_processed_at", F.current_timestamp())
df = df.withColumn("_job_name", F.lit(args["JOB_NAME"]))
info("  Cleansing complete.")


# ── Step 4: Deduplication ─────────────────────────────────────────────────
info("STEP 4: Deduplicating...")

# Partition by video_id + region + trending_date_parsed.
# Critically: region is part of the key so a video that trended in BOTH
# CA and US is kept as TWO separate rows (one per region), not collapsed.
# Previously region was missing from dedup key causing CA/RU to vanish.
from pyspark.sql.window import Window

before_dedup = df.count()
window = Window.partitionBy("video_id", "region", "trending_date_parsed").orderBy(
    F.col("_processed_at").desc()
)
df = (
    df.withColumn("_row_num", F.row_number().over(window))
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")
)

after_dedup = df.count()
info(f"  Rows before dedup : {before_dedup:,}")
info(f"  Rows after dedup  : {after_dedup:,}")
info(f"  Duplicates removed: {before_dedup - after_dedup:,}")
info("  Row counts per region after dedup:")
df.groupBy("region").count().orderBy("region").show(truncate=False)

clean_count = after_dedup


# ── Step 5: Data Quality Checks ───────────────────────────────────────────────
info("STEP 5: Running data quality checks...")

dq_issues = []

# ── 5a. Null checks per column, broken down by region ────────────────────
for col_name in ["video_id", "title", "channel_title", "views"]:
    null_count = df.filter(F.col(col_name).isNull()).count()
    null_pct = round(null_count / clean_count * 100, 2) if clean_count > 0 else 0
    if null_count > 0:
        warn(f"  DQ FAIL: '{col_name}' — {null_count:,} nulls ({null_pct}% of rows)")
        warn(f"    Breakdown by region:")
        df.filter(F.col(col_name).isNull()).groupBy("region").count().orderBy(
            "region"
        ).show(truncate=False)
        dq_issues.append(f"{col_name}: {null_count} nulls ({null_pct}%)")
    else:
        info(f"  DQ OK : '{col_name}' — 0 nulls")

# ── 5b. Negative views check ───────────────────────────────────────────────
negative_views = df.filter(F.col("views") < 0).count()
if negative_views > 0:
    warn(f"  DQ FAIL: {negative_views:,} records with negative views")
    dq_issues.append(f"views: {negative_views} negative")
else:
    info("  DQ OK : 'views' — no negative values")

# ── 5c. Unparsed dates check ───────────────────────────────────────────────
bad_dates = df.filter(
    F.col("trending_date_parsed") == F.lit("1900-01-01").cast("date")
).count()
if bad_dates > 0:
    warn(
        f"  DQ WARN: {bad_dates:,} rows used fallback date 1900-01-01 (unparseable trending_date)"
    )
    dq_issues.append(f"trending_date: {bad_dates} unparseable")
else:
    info("  DQ OK : 'trending_date_parsed' — all dates valid")

# ── 5d. Duplicate video_id check (within same region+date) ────────────────
duplicates_remaining = (
    df.count()
    - df.dropDuplicates(["video_id", "region", "trending_date_parsed"]).count()
)
if duplicates_remaining > 0:
    warn(
        f"  DQ WARN: {duplicates_remaining:,} duplicate video+region+date combinations remain"
    )
    dq_issues.append(f"duplicates: {duplicates_remaining} remaining")
else:
    info("  DQ OK : no duplicate video+region+date combinations")

# ── 5e. Final summary ────────────────────────────────────────────────────
dq_passed = len(dq_issues) == 0
if dq_passed:
    info("  Overall DQ: PASSED ✔")
else:
    warn(f"  Overall DQ: FAILED ✖ — {len(dq_issues)} issue(s):")
    for issue in dq_issues:
        warn(f"    - {issue}")


# ── Step 6: Write to Silver ───────────────────────────────────────────────────
info("STEP 6: Writing to Silver layer...")
info(f"  Target path   : {SILVER_PATH}")
info(f"  Target catalog: {SILVER_DB}.{SILVER_TABLE}")
info(f"  Partition key : region")
info(f"  Format        : Parquet (snappy)")

dynamic_frame = DynamicFrame.fromDF(df, glueContext, "silver_statistics")

sink = glueContext.getSink(
    connection_type="s3",
    path=SILVER_PATH,
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=["region"],
)
sink.setCatalogInfo(catalogDatabase=SILVER_DB, catalogTableName=SILVER_TABLE)
sink.setFormat("glueparquet", compression="snappy")
sink.writeFrame(dynamic_frame)

info(f"  Write complete: {clean_count:,} rows written to {SILVER_PATH}")


# ── Summary ───────────────────────────────────────────────────────────────────
info("=" * 60)
info("JOB COMPLETE: bronze_to_silver_statistics")
info(f"  Regions loaded  : {len(regions_loaded)} {[r.upper() for r in regions_loaded]}")
info(
    f"  Regions skipped : {len(regions_skipped)} {[r.upper() for r in regions_skipped]}"
)
info(f"  Rows read       : {initial_count:,}")
info(f"  Rows written    : {clean_count:,}")
info(f"  Rows removed    : {initial_count - clean_count:,} (nulls + duplicates)")
info(f"  DQ result       : {'PASSED' if dq_passed else 'WARNINGS present'}")
info(f"  Silver path     : {SILVER_PATH}")
info("=" * 60)

job.commit()
