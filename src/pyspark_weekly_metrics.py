"""
Weekly KPIs for All Café & competitors using PySpark.

Inputs (from Flink sinks, JSON):
  - GOOGLE_SINK_PATH: enriched google reviews
  - INSTAGRAM_SINK_PATH: enriched instagram posts

Outputs (curated, CSV or Parquet):
  - google_weekly_metrics
  - google_weekly_sentiment
  - instagram_weekly_metrics
  - instagram_weekly_sentiment
"""

import os
from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    weekofyear,
    year,
    avg,
    count,
    sum as _sum,
)

# Load environment variables
BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"
load_dotenv(dotenv_path=ENV_PATH)

# -------------------------------------------------------------------
# Config: adapt paths to your HDFS / Docker volume layout
# -------------------------------------------------------------------

GOOGLE_SINK_PATH = os.getenv(
    "GOOGLE_SINK_PATH", "hdfs://namenode:8020/data/google_enriched"
)
INSTAGRAM_SINK_PATH = os.getenv(
    "INSTAGRAM_SINK_PATH", "hdfs://namenode:8020/data/instagram_enriched"
)

GOOGLE_WEEKLY_OUT = os.getenv(
    "GOOGLE_WEEKLY_OUT", "hdfs://namenode:8020/data/curated/google_weekly_metrics"
)
GOOGLE_SENT_OUT = os.getenv(
    "GOOGLE_SENT_OUT", "hdfs://namenode:8020/data/curated/google_weekly_sentiment"
)
IG_WEEKLY_OUT = os.getenv(
    "IG_WEEKLY_OUT", "hdfs://namenode:8020/data/curated/instagram_weekly_metrics"
)
IG_SENT_OUT = os.getenv(
    "IG_SENT_OUT", "hdfs://namenode:8020/data/curated/instagram_weekly_sentiment"
)

# -------------------------------------------------------------------
# Spark session
# -------------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("AllCafeWeeklyKPIs")
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("[SPARK] All Café Weekly KPIs Job Started")
print(f"[SPARK] Reading Google reviews from: {GOOGLE_SINK_PATH}")
print(f"[SPARK] Reading Instagram posts from: {INSTAGRAM_SINK_PATH}")

# -------------------------------------------------------------------
# Helper: add year + week columns
# -------------------------------------------------------------------

def with_week(df, time_col="event_time"):
    """Add year and week columns based on event_time."""
    return (
        df
        .withColumn("event_ts", to_timestamp(col(time_col)))
        .withColumn("year", year(col("event_ts")))
        .withColumn("week", weekofyear(col("event_ts")))
    )


# -------------------------------------------------------------------
# 1) GOOGLE REVIEWS WEEKLY METRICS
# -------------------------------------------------------------------

try:
    print("[SPARK] Reading enriched Google reviews...")
    google_raw = spark.read.json(GOOGLE_SINK_PATH)
    
    # Expected columns from Flink:
    #   review_id, rating, sentiment_compound, sentiment_label, brand, event_time, ...
    google = with_week(google_raw)
    
    google.createOrReplaceTempView("google_reviews")
    
    # Core weekly KPIs per brand
    google_weekly = (
        google.groupBy("year", "week", "brand")
        .agg(
            count("*").alias("total_reviews"),
            avg(col("rating").cast("double")).alias("avg_rating"),
            avg("sentiment_compound").alias("avg_sentiment"),
        )
        .orderBy("year", "week", "brand")
    )
    
    print(f"[SPARK] Writing google weekly metrics to: {GOOGLE_WEEKLY_OUT}")
    google_weekly.coalesce(1).write.mode("overwrite").option("header", True).csv(GOOGLE_WEEKLY_OUT)
    
    # Sentiment distribution per week & brand
    google_sentiment = (
        google.groupBy("year", "week", "brand", "sentiment_label")
        .agg(count("*").alias("count_reviews"))
        .orderBy("year", "week", "brand", "sentiment_label")
    )
    
    print(f"[SPARK] Writing google weekly sentiment to: {GOOGLE_SENT_OUT}")
    google_sentiment.coalesce(1).write.mode("overwrite").option("header", True).csv(GOOGLE_SENT_OUT)
    
    print("[SPARK] ✓ Google reviews metrics completed")
    
except Exception as e:
    print(f"[SPARK] ✗ Error processing Google reviews: {e}")


# -------------------------------------------------------------------
# 2) INSTAGRAM POSTS WEEKLY METRICS
# -------------------------------------------------------------------

try:
    print("[SPARK] Reading enriched Instagram posts...")
    ig_raw = spark.read.json(INSTAGRAM_SINK_PATH)
    
    # Expected columns from Flink:
    #   post_id, engagement_score, likes_count, comments_count,
    #   sentiment_compound, sentiment_label, brand, event_time, ...
    ig = with_week(ig_raw)
    
    ig.createOrReplaceTempView("instagram_posts")
    
    ig_weekly = (
        ig.groupBy("year", "week", "brand")
        .agg(
            count("*").alias("total_posts"),
            _sum("engagement_score").alias("total_engagement"),
            avg("engagement_score").alias("avg_engagement"),
            avg("sentiment_compound").alias("avg_sentiment"),
        )
        .orderBy("year", "week", "brand")
    )
    
    print(f"[SPARK] Writing instagram weekly metrics to: {IG_WEEKLY_OUT}")
    ig_weekly.coalesce(1).write.mode("overwrite").option("header", True).csv(IG_WEEKLY_OUT)
    
    ig_sentiment = (
        ig.groupBy("year", "week", "brand", "sentiment_label")
        .agg(count("*").alias("count_posts"))
        .orderBy("year", "week", "brand", "sentiment_label")
    )
    
    print(f"[SPARK] Writing instagram weekly sentiment to: {IG_SENT_OUT}")
    ig_sentiment.coalesce(1).write.mode("overwrite").option("header", True).csv(IG_SENT_OUT)
    
    print("[SPARK] ✓ Instagram posts metrics completed")
    
except Exception as e:
    print(f"[SPARK] ✗ Error processing Instagram posts: {e}")


# -------------------------------------------------------------------
# Final Summary
# -------------------------------------------------------------------

print("\n" + "="*60)
print("[SPARK] Weekly KPI batch job completed successfully")
print("="*60)
print("\nOutput locations:")
print(f"  • Google weekly metrics:    {GOOGLE_WEEKLY_OUT}")
print(f"  • Google sentiment dist:    {GOOGLE_SENT_OUT}")
print(f"  • Instagram weekly metrics: {IG_WEEKLY_OUT}")
print(f"  • Instagram sentiment dist: {IG_SENT_OUT}")
print("\nThese CSVs can now be consumed by Streamlit dashboards.")
print("="*60 + "\n")

spark.stop()
