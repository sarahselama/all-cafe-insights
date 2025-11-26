"""
Kafka stream consumer for All Café reviews and Instagram posts.

This consumer:
1. Listens to google_reviews_raw and instagram_posts_raw Kafka topics
2. Applies real-time sentiment analysis using VADER
3. Writes enriched data to PostgreSQL cleaned tables
4. Runs continuously as a streaming ETL process
"""

import json
import os
import psycopg2
from psycopg2.extras import Json
from kafka import KafkaConsumer
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables
BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"
load_dotenv(dotenv_path=ENV_PATH)

# Database configuration
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")

# Kafka configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

# Initialize database connection
print(f"[DB] Connecting to {DB_USER}@{DB_HOST}:{DB_PORT}/{DB_NAME}")
DB = psycopg2.connect(
    dbname=DB_NAME,
    user=DB_USER,
    password=DB_PASSWORD,
    host=DB_HOST,
    port=DB_PORT,
)
DB.autocommit = True

# Create cleaned tables if they don't exist
def ensure_cleaned_tables_exist():
    """Create cleaned tables for Google reviews and Instagram posts."""
    with DB.cursor() as cur:
        # Google reviews cleaned table
        cur.execute("""
            CREATE TABLE IF NOT EXISTS google_reviews_cleaned (
                id SERIAL PRIMARY KEY,
                review_id TEXT UNIQUE,
                author_name TEXT,
                rating INTEGER,
                text TEXT,
                published_at TEXT,
                place_name TEXT,
                place_url TEXT,
                sentiment_compound REAL,
                sentiment_label TEXT,
                raw_json JSONB,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        # Instagram posts cleaned table
        cur.execute("""
            CREATE TABLE IF NOT EXISTS instagram_posts_cleaned (
                id SERIAL PRIMARY KEY,
                post_id TEXT UNIQUE,
                caption TEXT,
                owner_full_name TEXT,
                owner_username TEXT,
                post_url TEXT,
                comments_count INTEGER,
                likes_count INTEGER,
                posted_at TEXT,
                sentiment_compound REAL,
                sentiment_label TEXT,
                raw_json JSONB,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
    print("[DB] Cleaned tables ensured.")

ensure_cleaned_tables_exist()

# Initialize Kafka consumer
consumer = KafkaConsumer(
    "google_reviews_raw",
    "instagram_posts_raw",
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="cleanse_enrich_consumer_group",
    enable_auto_commit=True
)

# Initialize sentiment analyzer
analyzer = SentimentIntensityAnalyzer()

def compute_sentiment(text):
    """Compute sentiment score and label from text."""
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

def insert_cleaned_google(r):
    """Insert enriched Google review into cleaned table."""
    review_id = r.get("reviewId") or r.get("id") or r.get("dataId")
    author_name = r.get("name") or r.get("userName") or r.get("authorName")
    rating = r.get("stars") or r.get("rating")
    text = r.get("text") or r.get("reviewText") or ""
    published_at = r.get("publishedAtDate") or r.get("date") or r.get("time")
    place_name = r.get("title") or r.get("placeName")
    place_url = r.get("url") or r.get("placeUrl")
    
    score, label = compute_sentiment(text)
    
    with DB.cursor() as cur:
        cur.execute("""
            INSERT INTO google_reviews_cleaned (
                review_id, author_name, rating, text, published_at,
                place_name, place_url, sentiment_compound, sentiment_label, raw_json
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (review_id) DO NOTHING
        """, (
            review_id, author_name, rating, text, published_at,
            place_name, place_url, score, label, Json(r)
        ))

def insert_cleaned_instagram(p):
    """Insert enriched Instagram post into cleaned table."""
    post_id = p.get("id") or p.get("shortCode")
    caption = p.get("caption") or ""
    owner_full_name = p.get("ownerFullName")
    owner_username = p.get("ownerUsername")
    
    # Handle nested owner object
    if not owner_username and isinstance(p.get("owner"), dict):
        owner_username = p.get("owner").get("username")
        owner_full_name = p.get("owner").get("full_name")
    
    post_url = p.get("url") or p.get("postUrl")
    comments_count = p.get("commentsCount")
    likes_count = p.get("likesCount") or p.get("likes")
    posted_at = p.get("timestamp") or p.get("date")
    
    score, label = compute_sentiment(caption)
    
    with DB.cursor() as cur:
        cur.execute("""
            INSERT INTO instagram_posts_cleaned (
                post_id, caption, owner_full_name, owner_username,
                post_url, comments_count, likes_count, posted_at,
                sentiment_compound, sentiment_label, raw_json
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (post_id) DO NOTHING
        """, (
            post_id, caption, owner_full_name, owner_username,
            post_url, comments_count, likes_count, posted_at,
            score, label, Json(p)
        ))

# Main streaming loop
print("[KAFKA] Kafka stream processor running...")
print(f"[KAFKA] Listening to topics: google_reviews_raw, instagram_posts_raw")

processed_count = {"google": 0, "instagram": 0}

try:
    for msg in consumer:
        data = msg.value
        
        if msg.topic == "google_reviews_raw":
            try:
                insert_cleaned_google(data)
                processed_count["google"] += 1
                if processed_count["google"] % 10 == 0:
                    print(f"[STREAM] Processed {processed_count['google']} Google reviews")
            except Exception as e:
                print(f"[ERROR] Failed to process Google review: {e}")
        
        elif msg.topic == "instagram_posts_raw":
            try:
                insert_cleaned_instagram(data)
                processed_count["instagram"] += 1
                if processed_count["instagram"] % 10 == 0:
                    print(f"[STREAM] Processed {processed_count['instagram']} Instagram posts")
            except Exception as e:
                print(f"[ERROR] Failed to process Instagram post: {e}")

except KeyboardInterrupt:
    print("\n[KAFKA] Shutting down stream processor...")
    print(f"[KAFKA] Final stats: {processed_count['google']} Google reviews, {processed_count['instagram']} Instagram posts")
finally:
    consumer.close()
    DB.close()
    print("[KAFKA] Stream processor stopped.")
