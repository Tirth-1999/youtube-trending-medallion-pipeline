"""
Glue Job: Silver → Gold (Analytics Aggregations)
─────────────────────────────────────────────────
Reads cleansed statistics and reference data from Silver,
joins them, and produces business-level aggregations in the Gold layer.

Gold tables produced:
  1. trending_analytics   — Daily trending summaries per region
  2. channel_analytics    — Channel performance metrics
  3. category_analytics   — Category-level trends over time

Job Parameters:
    --JOB_NAME              — Glue job name
    --silver_database       — Silver Glue catalog database
    --gold_bucket           — Gold S3 bucket
    --gold_database         — Gold Glue catalog database
"""

import logging
import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ── Logging ───────────────────────────────────────────────────────────────────
# Use Python's standard logging so output appears in CloudWatch.
# glueContext.get_logger() only writes to internal Glue logs.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger(__name__)


def info(msg):
    log.info(msg)


def warn(msg):
    log.warning(msg)


# ── Job Setup ─────────────────────────────────────────────────────────────────
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "silver_database",
        "gold_bucket",
        "gold_database",
    ],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

SILVER_DB = args["silver_database"]
GOLD_BUCKET = args["gold_bucket"]
GOLD_DB = args["gold_database"]

GOLD_PATHS = {
    "trending_analytics": f"s3://{GOLD_BUCKET}/youtube/trending_analytics/",
    "channel_analytics": f"s3://{GOLD_BUCKET}/youtube/channel_analytics/",
    "category_analytics": f"s3://{GOLD_BUCKET}/youtube/category_analytics/",
}

info("=" * 60)
info("JOB START: silver_to_gold_analytics")
info(f"  Silver database : {SILVER_DB}")
info(f"  Gold bucket     : {GOLD_BUCKET}")
info(f"  Gold database   : {GOLD_DB}")
for table, path in GOLD_PATHS.items():
    info(f"  {table:25s} → {path}")
info("=" * 60)


# ── Step 1: Read Silver Statistics ────────────────────────────────────────────
info("STEP 1: Reading Silver statistics table...")

try:
    stats_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=SILVER_DB,
        table_name="clean_statistics",
        transformation_ctx="stats",
    )
    stats_df = stats_dyf.toDF()
    stats_count = stats_df.count()
    info(f"  Loaded {stats_count:,} rows from {SILVER_DB}.clean_statistics")
except Exception as e:
    warn(f"  FATAL: Could not read Silver statistics table: {e}")
    job.commit()
    sys.exit(1)

if stats_count == 0:
    warn("  Silver statistics table is empty — nothing to aggregate. Exiting.")
    job.commit()
    sys.exit(0)

# ── 1a. Validate required columns exist ───────────────────────────────────────
required_cols = {
    "video_id",
    "title",
    "channel_title",
    "category_id",
    "views",
    "likes",
    "dislikes",
    "comment_count",
    "region",
    "trending_date_parsed",
    "like_ratio",
    "engagement_rate",
}
missing_cols = required_cols - set(stats_df.columns)
if missing_cols:
    warn(f"  FATAL: Silver table is missing required columns: {missing_cols}")
    warn(f"  Columns present: {stats_df.columns}")
    job.commit()
    sys.exit(1)
else:
    info(f"  All required columns present: {sorted(required_cols)}")

# ── 1b. Silver DQ snapshot before aggregating ─────────────────────────────────
info("  Silver DQ snapshot:")
info(f"    Rows                : {stats_count:,}")
info(f"    Regions present     :")
stats_df.groupBy("region").count().orderBy("region").show(truncate=False)

null_video_ids = stats_df.filter(F.col("video_id").isNull()).count()
null_titles = stats_df.filter(F.col("title").isNull()).count()
null_channels = stats_df.filter(F.col("channel_title").isNull()).count()
zero_views = stats_df.filter(F.col("views") == 0).count()

info(f"    Null video_ids      : {null_video_ids:,}")
info(f"    Null titles         : {null_titles:,}")
info(f"    Null channel_titles : {null_channels:,}")
info(f"    Zero-view rows      : {zero_views:,}")

if null_video_ids > 0:
    warn(
        f"  DQ WARN: {null_video_ids:,} null video_ids in Silver — these will skew aggregations"
    )
if null_titles > stats_count * 0.1:
    warn(
        f"  DQ WARN: >10% of titles are null ({null_titles:,}/{stats_count:,}) — Silver may need re-processing"
    )


# ── Step 2: Read Silver Reference Data (category names) ───────────────────────
info("STEP 2: Reading Silver reference data for category names...")

category_lookup = None
try:
    ref_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=SILVER_DB,
        table_name="clean_reference_data",
        transformation_ctx="ref",
    )
    ref_df = ref_dyf.toDF()
    ref_count = ref_df.count()
    info(f"  Loaded {ref_count:,} rows from {SILVER_DB}.clean_reference_data")
    info(f"  Reference columns: {ref_df.columns}")

    # Handle different column naming conventions from Glue Crawler
    if "id" in ref_df.columns and "snippet.title" in ref_df.columns:
        category_lookup = ref_df.select(
            F.col("id").cast("long").alias("category_id"),
            F.col("`snippet.title`").alias("category_name"),
        ).dropDuplicates(["category_id"])
        info("  Category lookup built using 'snippet.title' column")

    elif "id" in ref_df.columns and "snippet_title" in ref_df.columns:
        category_lookup = ref_df.select(
            F.col("id").cast("long").alias("category_id"),
            F.col("snippet_title").alias("category_name"),
        ).dropDuplicates(["category_id"])
        info("  Category lookup built using 'snippet_title' column")

    else:
        warn(
            f"  Could not find expected category title column. Columns found: {ref_df.columns}"
        )
        warn("  Proceeding without category names — category_name will be 'Unknown'")

    if category_lookup is not None:
        lookup_count = category_lookup.count()
        info(f"  Category lookup: {lookup_count} unique categories")
        category_lookup.orderBy("category_id").show(truncate=False)

except Exception as e:
    warn(f"  Reference table not found or unreadable: {e}")
    warn("  Proceeding without category names — category_name will be 'Unknown'")

# ── Step 3: Join category names onto stats ────────────────────────────────────
info("STEP 3: Joining category names onto statistics...")

if category_lookup is not None:
    stats_df = stats_df.withColumn("category_id", F.col("category_id").cast("long"))
    before_join = stats_df.count()
    stats_df = stats_df.join(F.broadcast(category_lookup), on="category_id", how="left")
    after_join = stats_df.count()

    # Confirm join didn't explode or lose rows
    if after_join != before_join:
        warn(
            f"  DQ WARN: Row count changed after join: {before_join:,} → {after_join:,}"
        )
    else:
        info(f"  Join OK — row count unchanged: {after_join:,}")

    unmatched = stats_df.filter(F.col("category_name").isNull()).count()
    if unmatched > 0:
        warn(
            f"  {unmatched:,} rows had no matching category — will be set to 'Unknown'"
        )
        warn("  Unmatched category_ids:")
        stats_df.filter(F.col("category_name").isNull()).groupBy(
            "category_id"
        ).count().orderBy("category_id").show(truncate=False)
else:
    info("  No category lookup available — skipping join")

# Guarantee category_name always exists
if "category_name" not in stats_df.columns:
    stats_df = stats_df.withColumn("category_name", F.lit("Unknown"))
else:
    stats_df = stats_df.fillna("Unknown", subset=["category_name"])

info(
    f"  Final stats DataFrame: {stats_df.count():,} rows, {len(stats_df.columns)} columns"
)


# ══════════════════════════════════════════════════════════════════════════════
# STEP 4: GOLD TABLE 1 — Trending Analytics
# Daily trending summary per region
# ══════════════════════════════════════════════════════════════════════════════
info("STEP 4: Building Gold table — trending_analytics...")

trending = stats_df.groupBy("region", "trending_date_parsed").agg(
    F.count("video_id").alias("total_videos"),
    F.sum("views").alias("total_views"),
    F.sum("likes").alias("total_likes"),
    F.sum("dislikes").alias("total_dislikes"),
    F.sum("comment_count").alias("total_comments"),
    F.round(F.avg("views"), 2).alias("avg_views_per_video"),
    F.round(F.avg("like_ratio"), 4).alias("avg_like_ratio"),
    F.round(F.avg("engagement_rate"), 4).alias("avg_engagement_rate"),
    F.max("views").alias("max_views"),
    F.countDistinct("channel_title").alias("unique_channels"),
    F.countDistinct("category_id").alias("unique_categories"),
)
trending = trending.withColumn("_aggregated_at", F.current_timestamp())

trending_count = trending.count()
info(f"  trending_analytics: {trending_count:,} rows")
info("  Sample (top 5 by total_views):")
trending.orderBy(F.col("total_views").desc()).show(5, truncate=False)

# DQ: every region should have at least one row
trending_regions = [r["region"] for r in trending.select("region").distinct().collect()]
info(f"  Regions in trending_analytics: {sorted(trending_regions)}")
if len(trending_regions) == 0:
    warn("  DQ WARN: trending_analytics produced 0 regions")

trending_dyf = DynamicFrame.fromDF(trending, glueContext, "trending")
sink1 = glueContext.getSink(
    connection_type="s3",
    path=GOLD_PATHS["trending_analytics"],
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=["region"],
)
sink1.setCatalogInfo(catalogDatabase=GOLD_DB, catalogTableName="trending_analytics")
sink1.setFormat("glueparquet", compression="snappy")
sink1.writeFrame(trending_dyf)
info(f"  Written {trending_count:,} rows → {GOLD_PATHS['trending_analytics']}")


# ══════════════════════════════════════════════════════════════════════════════
# STEP 5: GOLD TABLE 2 — Channel Analytics
# Per-channel performance metrics per region
# ══════════════════════════════════════════════════════════════════════════════
info("STEP 5: Building Gold table — channel_analytics...")

channel = stats_df.groupBy("channel_title", "region").agg(
    F.countDistinct("video_id").alias("total_videos"),
    F.sum("views").alias("total_views"),
    F.sum("likes").alias("total_likes"),
    F.sum("comment_count").alias("total_comments"),
    F.round(F.avg("views"), 2).alias("avg_views_per_video"),
    F.round(F.avg("engagement_rate"), 4).alias("avg_engagement_rate"),
    F.max("views").alias("peak_views"),
    F.count("trending_date_parsed").alias("times_trending"),
    F.min("trending_date_parsed").alias("first_trending_date"),
    F.max("trending_date_parsed").alias("last_trending_date"),
    F.collect_set("category_name").alias("categories"),
)

# Rank channels by total views within each region
window_rank = Window.partitionBy("region").orderBy(F.col("total_views").desc())
channel = channel.withColumn("rank_in_region", F.row_number().over(window_rank))
channel = channel.withColumn("_aggregated_at", F.current_timestamp())

channel_count = channel.count()
info(f"  channel_analytics: {channel_count:,} rows")

# DQ: warn if channel_title nulls exist — they group as one "null channel"
null_channels_gold = channel.filter(F.col("channel_title").isNull()).count()
if null_channels_gold > 0:
    warn(
        f"  DQ WARN: {null_channels_gold:,} rows have null channel_title in Gold — likely bad Silver data"
    )

info("  Top 5 channels by total views (all regions):")
channel.orderBy(F.col("total_views").desc()).select(
    "channel_title", "region", "total_videos", "total_views", "rank_in_region"
).show(5, truncate=False)

channel_dyf = DynamicFrame.fromDF(channel, glueContext, "channel")
sink2 = glueContext.getSink(
    connection_type="s3",
    path=GOLD_PATHS["channel_analytics"],
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=["region"],
)
sink2.setCatalogInfo(catalogDatabase=GOLD_DB, catalogTableName="channel_analytics")
sink2.setFormat("glueparquet", compression="snappy")
sink2.writeFrame(channel_dyf)
info(f"  Written {channel_count:,} rows → {GOLD_PATHS['channel_analytics']}")


# ══════════════════════════════════════════════════════════════════════════════
# STEP 6: GOLD TABLE 3 — Category Analytics
# Category performance over time per region
# ══════════════════════════════════════════════════════════════════════════════
info("STEP 6: Building Gold table — category_analytics...")

category = stats_df.groupBy(
    "category_name", "category_id", "region", "trending_date_parsed"
).agg(
    F.count("video_id").alias("video_count"),
    F.sum("views").alias("total_views"),
    F.sum("likes").alias("total_likes"),
    F.sum("comment_count").alias("total_comments"),
    F.round(F.avg("engagement_rate"), 4).alias("avg_engagement_rate"),
    F.countDistinct("channel_title").alias("unique_channels"),
)

# Category share of views per region per day
window_total = Window.partitionBy("region", "trending_date_parsed")
category = category.withColumn(
    "view_share_pct",
    F.round(F.col("total_views") / F.sum("total_views").over(window_total) * 100, 2),
)
category = category.withColumn("_aggregated_at", F.current_timestamp())

category_count = category.count()
info(f"  category_analytics: {category_count:,} rows")

# DQ: Unknown categories dominating is a sign Silver reference data is missing
unknown_rows = category.filter(F.col("category_name") == "Unknown").count()
unknown_pct = round(unknown_rows / category_count * 100, 1) if category_count > 0 else 0
if unknown_pct > 20:
    warn(
        f"  DQ WARN: {unknown_pct}% of category rows are 'Unknown' ({unknown_rows:,}/{category_count:,})"
    )
    warn(
        "  This usually means the Silver reference data table is missing or join failed"
    )
else:
    info(f"  DQ OK: 'Unknown' category = {unknown_pct}% ({unknown_rows:,} rows)")

info("  Top 5 categories by total views:")
category.groupBy("category_name").agg(F.sum("total_views").alias("views")).orderBy(
    F.col("views").desc()
).show(5, truncate=False)

category_dyf = DynamicFrame.fromDF(category, glueContext, "category")
sink3 = glueContext.getSink(
    connection_type="s3",
    path=GOLD_PATHS["category_analytics"],
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=["region"],
)
sink3.setCatalogInfo(catalogDatabase=GOLD_DB, catalogTableName="category_analytics")
sink3.setFormat("glueparquet", compression="snappy")
sink3.writeFrame(category_dyf)
info(f"  Written {category_count:,} rows → {GOLD_PATHS['category_analytics']}")


# ── Final Summary ─────────────────────────────────────────────────────────────
info("=" * 60)
info("JOB COMPLETE: silver_to_gold_analytics")
info(f"  Silver rows read        : {stats_count:,}")
info(
    f"  trending_analytics rows : {trending_count:,}  → {GOLD_PATHS['trending_analytics']}"
)
info(
    f"  channel_analytics rows  : {channel_count:,}  → {GOLD_PATHS['channel_analytics']}"
)
info(
    f"  category_analytics rows : {category_count:,}  → {GOLD_PATHS['category_analytics']}"
)
info(f"  Category 'Unknown' pct  : {unknown_pct}%")
info("=" * 60)

job.commit()
