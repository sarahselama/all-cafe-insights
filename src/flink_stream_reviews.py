"""
Flink streaming job for All Café:

- Consumes raw Google Reviews and Instagram posts from Kafka
- Parses JSON
- Adds VADER sentiment + simple brand tagging
- Deduplicates by review_id / post_id
- Writes enriched JSON to HDFS (curated layer)
"""

import json
import os
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from pyflink.datastream import (
    StreamExecutionEnvironment,
    TimeCharacteristic,
)
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.connectors.file_system import FileSink, OutputFileConfig
from pyflink.common.serialization import SimpleStringSchema, Encoder
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common import Types
from pyflink.common.typeinfo import Types as TypesInfo
from pyflink.datastream.functions import MapFunction, KeyedProcessFunction, RuntimeContext

# Load environment variables
BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"
load_dotenv(dotenv_path=ENV_PATH)

# -------------------------------------------------------------------
# Config
# -------------------------------------------------------------------

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
GOOGLE_TOPIC = "google_reviews_raw"
INSTAGRAM_TOPIC = "instagram_posts_raw"

# HDFS paths - change these if using local filesystem
GOOGLE_SINK_PATH = os.getenv("GOOGLE_SINK_PATH", "hdfs://namenode:8020/data/google_enriched")
INSTAGRAM_SINK_PATH = os.getenv("INSTAGRAM_SINK_PATH", "hdfs://namenode:8020/data/instagram_enriched")

analyzer = SentimentIntensityAnalyzer()


# -------------------------------------------------------------------
# Helper functions
# -------------------------------------------------------------------

def compute_sentiment(text: str):
    """Compute sentiment score and label."""
    if not text:
        return 0.0, "neutral"
    score = analyzer.polarity_scores(text)["compound"]
    if score >= 0.05:
        label = "positive"
    elif score <= -0.05:
        label = "negative"
    else:
        label = "neutral"
    return score, label


# -------------------------------------------------------------------
# Map Functions for enrichment
# -------------------------------------------------------------------

class ParseJsonMap(MapFunction):
    """Parse JSON string to dictionary."""
    def map(self, value: str):
        try:
            return json.loads(value)
        except Exception as e:
            print(f"[ERROR] Failed to parse JSON: {e}")
            return {}


class EnrichGoogleMap(MapFunction):
    """Enrich Google review with sentiment and brand detection."""
    def map(self, raw: dict) -> str:
        review_id = raw.get("reviewId") or raw.get("id") or raw.get("dataId")
        text = raw.get("text") or raw.get("reviewText") or ""
        rating = raw.get("rating") or raw.get("stars")
        place_name = raw.get("title") or raw.get("placeName")
        place_url = raw.get("url") or raw.get("placeUrl")
        author_name = raw.get("userName") or raw.get("authorName") or raw.get("name")
        
        score, label = compute_sentiment(text)
        
        # Simple brand detection
        brand = "all_cafe" if place_name and "all" in place_name.lower() else "competitor"
        
        enriched = {
            "review_id": review_id,
            "author_name": author_name,
            "rating": rating,
            "text": text,
            "place_name": place_name,
            "place_url": place_url,
            "sentiment_compound": score,
            "sentiment_label": label,
            "brand": brand,
            "event_time": datetime.utcnow().isoformat() + "Z",
            "raw": raw,
        }
        return json.dumps(enriched)


class EnrichInstagramMap(MapFunction):
    """Enrich Instagram post with sentiment and brand detection."""
    def map(self, raw: dict) -> str:
        post_id = raw.get("id") or raw.get("shortCode")
        caption = raw.get("caption") or ""
        likes = raw.get("likesCount") or raw.get("likes") or 0
        comments = raw.get("commentsCount") or 0
        url = raw.get("url") or raw.get("postUrl")
        
        owner_name = raw.get("ownerFullName") or raw.get("ownerUsername")
        if not owner_name and isinstance(raw.get("owner"), dict):
            owner_name = raw.get("owner").get("full_name") or raw.get("owner").get("username")
        
        score, label = compute_sentiment(caption)
        
        # Brand detection from owner name
        brand = "all_cafe"
        if owner_name:
            ln = owner_name.lower()
            if "claro" in ln:
                brand = "claro"
            elif "toga" in ln or "taga" in ln:
                brand = "toga"
            elif "benchmark" in ln:
                brand = "benchmark"
        
        enriched = {
            "post_id": post_id,
            "caption": caption,
            "owner_name": owner_name,
            "post_url": url,
            "likes_count": likes,
            "comments_count": comments,
            "engagement_score": likes + comments,
            "sentiment_compound": score,
            "sentiment_label": label,
            "brand": brand,
            "event_time": datetime.utcnow().isoformat() + "Z",
            "raw": raw,
        }
        return json.dumps(enriched)


# -------------------------------------------------------------------
# Deduplication: keep first record per key in the stream
# -------------------------------------------------------------------

class DeduplicateById(KeyedProcessFunction):
    """Deduplicate records by key using keyed state."""
    
    def open(self, runtime_context: RuntimeContext):
        from pyflink.datastream.state import ValueStateDescriptor
        # Create state descriptor for tracking seen keys
        self.seen_descriptor = ValueStateDescriptor(
            "seen",
            Types.BOOLEAN()
        )
    
    def process_element(self, value, ctx):
        """Process element and deduplicate."""
        # Get state for current key
        state = self.get_runtime_context().get_state(self.seen_descriptor)
        already_seen = state.value()
        
        if already_seen:
            # Skip duplicates
            return
        
        # Mark as seen and emit
        state.update(True)
        yield value


# -------------------------------------------------------------------
# Simple String Encoder for FileSink
# -------------------------------------------------------------------

class SimpleStringEncoder(Encoder):
    """Encode strings for file sink."""
    def encode(self, element, stream):
        stream.write((element + '\n').encode('utf-8'))


# -------------------------------------------------------------------
# Extract key functions
# -------------------------------------------------------------------

class ExtractGoogleKey(MapFunction):
    """Extract review_id from JSON string."""
    def map(self, json_str: str) -> str:
        try:
            data = json.loads(json_str)
            return data.get("review_id", "unknown")
        except:
            return "unknown"


class ExtractInstagramKey(MapFunction):
    """Extract post_id from JSON string."""
    def map(self, json_str: str) -> str:
        try:
            data = json.loads(json_str)
            return data.get("post_id", "unknown")
        except:
            return "unknown"


# -------------------------------------------------------------------
# Main Flink job
# -------------------------------------------------------------------

def main():
    # Create execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    
    # Add Kafka connector JAR
    env.add_jars("file:///opt/flink/lib/flink-sql-connector-kafka-1.18.0.jar")
    
    print(f"[FLINK] Starting All Café streaming enrichment job...")
    print(f"[FLINK] Kafka broker: {KAFKA_BROKER}")
    
    # --------------------- Google Reviews stream --------------------
    print(f"[FLINK] Setting up Google reviews stream from topic: {GOOGLE_TOPIC}")
    
    google_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(GOOGLE_TOPIC)
        .set_group_id("flink-google-consumer")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    
    google_stream = env.from_source(
        google_source,
        WatermarkStrategy.no_watermarks(),
        "google_reviews_source",
    )
    
    # Parse, enrich, and deduplicate
    google_enriched = (
        google_stream
        .map(ParseJsonMap(), output_type=Types.MAP(Types.STRING(), Types.STRING()))
        .map(EnrichGoogleMap(), output_type=Types.STRING())
        .key_by(lambda s: json.loads(s).get("review_id", "unknown"), key_type=Types.STRING())
        .process(DeduplicateById(), output_type=Types.STRING())
    )
    
    # Write to HDFS
    google_sink = (
        FileSink
        .for_row_format(GOOGLE_SINK_PATH, SimpleStringEncoder())
        .with_output_file_config(
            OutputFileConfig.builder()
            .with_part_prefix("google_review")
            .with_part_suffix(".json")
            .build()
        )
        .build()
    )
    
    google_enriched.sink_to(google_sink).name("google_reviews_sink")
    print(f"[FLINK] Google reviews will be written to: {GOOGLE_SINK_PATH}")
    
    # --------------------- Instagram stream -------------------------
    print(f"[FLINK] Setting up Instagram stream from topic: {INSTAGRAM_TOPIC}")
    
    ig_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(INSTAGRAM_TOPIC)
        .set_group_id("flink-instagram-consumer")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    
    ig_stream = env.from_source(
        ig_source,
        WatermarkStrategy.no_watermarks(),
        "instagram_posts_source",
    )
    
    # Parse, enrich, and deduplicate
    ig_enriched = (
        ig_stream
        .map(ParseJsonMap(), output_type=Types.MAP(Types.STRING(), Types.STRING()))
        .map(EnrichInstagramMap(), output_type=Types.STRING())
        .key_by(lambda s: json.loads(s).get("post_id", "unknown"), key_type=Types.STRING())
        .process(DeduplicateById(), output_type=Types.STRING())
    )
    
    # Write to HDFS
    ig_sink = (
        FileSink
        .for_row_format(INSTAGRAM_SINK_PATH, SimpleStringEncoder())
        .with_output_file_config(
            OutputFileConfig.builder()
            .with_part_prefix("instagram_post")
            .with_part_suffix(".json")
            .build()
        )
        .build()
    )
    
    ig_enriched.sink_to(ig_sink).name("instagram_posts_sink")
    print(f"[FLINK] Instagram posts will be written to: {INSTAGRAM_SINK_PATH}")
    
    # --------------------- Execute -------------------------
    print("[FLINK] Executing streaming job...")
    env.execute("All Café – Flink Streaming Enrichment Job")


if __name__ == "__main__":
    main()
