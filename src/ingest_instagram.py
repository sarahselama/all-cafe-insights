"""
Ingest Instagram posts from Apify into PostgreSQL.

This script does for Instagram what ingest_google.py does for Google Maps:

1. Load configuration from cafe-insights/.env
   - DB connection settings
   - Apify token
   - Instagram Post Scraper Task ID

2. Trigger the Apify Instagram task (already configured in the UI).

3. Poll Apify until the run finishes.

4. Download the resulting dataset as JSON.

5. Ensure a target table 'instagram_posts' exists in PostgreSQL.

6. Insert posts into the table, avoiding duplicates based on post_id.
"""

from pathlib import Path
from dotenv import load_dotenv
import os
import time
import requests
import psycopg2
from psycopg2.extras import execute_values, Json
import json
from kafka import KafkaProducer
from kafka.errors import KafkaError


# -----------------------------------------------------------
# STEP 1: Load environment variables from cafe-insights/.env
# -----------------------------------------------------------

# __file__ -> .../ISIT312_project/src/ingest_instagram.py
BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"

print(f"[CONFIG] Loading .env from: {ENV_PATH}")
load_dotenv(dotenv_path=ENV_PATH)

# Apify configuration
APIFY_TOKEN = os.getenv("APIFY_TOKEN")
APIFY_TASK_IG = os.getenv("APIFY_TASK_IG")

# Database configuration
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")

# Kafka configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

# Initialize Kafka producer (will be None if Kafka is unavailable)
try:
    kafka_producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks=1,
        retries=3
    )
    print(f"[KAFKA] Connected to broker: {KAFKA_BROKER}")
except Exception as e:
    kafka_producer = None
    print(f"[KAFKA] Warning: Could not connect to Kafka broker: {e}")
    print("[KAFKA] Continuing with PostgreSQL-only mode...")


# -----------------------------------------------------------
# STEP 2: DB connection helper
# -----------------------------------------------------------

def get_db_connection():
    """
    Connect to PostgreSQL using credentials from .env.
    """
    print(f"[DB] Connecting to {DB_USER}@{DB_HOST}:{DB_PORT}/{DB_NAME}")
    conn = psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
    )
    conn.autocommit = True
    return conn


def publish_to_kafka(post, topic="instagram_posts_raw"):
    """
    Publish an Instagram post to Kafka topic.
    
    Args:
        post (dict): post data as dictionary
        topic (str): Kafka topic name
    
    Returns:
        bool: True if successful, False otherwise
    """
    if kafka_producer is None:
        return False
    
    try:
        future = kafka_producer.send(topic, post)
        kafka_producer.flush(timeout=2)
        return True
    except KafkaError as e:
        print(f"[KAFKA] Error publishing to {topic}: {e}")
        return False


# -----------------------------------------------------------
# STEP 3: Apify helper functions (start task, wait, download)
# -----------------------------------------------------------

def start_apify_task():
    """
    Start the Instagram Post Scraper task on Apify.

    The task itself (locations, hashtags, profile etc.) is configured
    in the Apify UI. Here we only trigger it via the API.
    """
    if not APIFY_TOKEN or not APIFY_TASK_IG:
        raise RuntimeError("APIFY_TOKEN or APIFY_TASK_IG not set in .env")

    url = f"https://api.apify.com/v2/actor-tasks/{APIFY_TASK_IG}/runs"
    params = {"token": APIFY_TOKEN}

    print(f"[APIFY] Starting Instagram task: {APIFY_TASK_IG}")
    resp = requests.post(url, params=params)
    resp.raise_for_status()

    data = resp.json()
    run_id = data["data"]["id"]
    print(f"[APIFY] Task started, run id = {run_id}")
    return run_id


def wait_for_run_to_finish(run_id, poll_interval=5):
    """
    Poll Apify until the run finishes.
    """
    status_url = f"https://api.apify.com/v2/actor-runs/{run_id}"
    params = {"token": APIFY_TOKEN}

    final_states = {"SUCCEEDED", "FAILED", "ABORTED"}
    print("[APIFY] Waiting for Instagram run to finish...")

    while True:
        resp = requests.get(status_url, params=params)
        resp.raise_for_status()
        data = resp.json()["data"]

        status = data["status"]
        print(f"[APIFY] Current status: {status}")

        if status in final_states:
            break

        time.sleep(poll_interval)

    if status != "SUCCEEDED":
        raise RuntimeError(f"Apify Instagram run ended with status = {status}")

    print("[APIFY] Run succeeded.")
    return data


def fetch_dataset_items(dataset_id):
    """
    Download Instagram posts from an Apify dataset as JSON list.
    """
    items_url = f"https://api.apify.com/v2/datasets/{dataset_id}/items"
    params = {
        "token": APIFY_TOKEN,
        "clean": "true",
        "format": "json",
    }

    print(f"[APIFY] Downloading dataset items for dataset {dataset_id}")
    resp = requests.get(items_url, params=params)
    resp.raise_for_status()
    items = resp.json()
    print(f"[APIFY] Retrieved {len(items)} posts.")
    return items


# -----------------------------------------------------------
# STEP 4: DB schema and insert logic
# -----------------------------------------------------------

def ensure_instagram_table_exists(conn):
    """
    Create instagram_posts table if it does not already exist.

    Columns are aligned with your Apify dataset:

    - caption         (caption)
    - owner_full_name (ownerFullName)
    - owner_username  (ownerUsername)
    - post_url        (url)
    - comments_count  (commentsCount)
    - first_comment   (firstComment)
    - likes_count     (likesCount)
    - posted_at       (timestamp)
    - raw_json        (full original JSON, as JSONB)
    """
    create_sql = """
    CREATE TABLE IF NOT EXISTS instagram_posts (
        id SERIAL PRIMARY KEY,
        post_id TEXT UNIQUE,
        caption TEXT,
        owner_full_name TEXT,
        owner_username TEXT,
        post_url TEXT,
        comments_count INTEGER,
        first_comment TEXT,
        likes_count INTEGER,
        posted_at TEXT,
        raw_json JSONB
    );
    """
    with conn.cursor() as cur:
        print("[DB] Ensuring table instagram_posts exists...")
        cur.execute(create_sql)

def transform_post(raw):
    """
    Map raw Apify IG post to DB schema, handling nested objects.
    """
    post_id = raw.get("id") or raw.get("shortCode")
    caption = raw.get("caption")
    
    # Handle nested owner object if it exists
    owner_full_name = raw.get("ownerFullName")
    owner_username = raw.get("ownerUsername")
    
    # Sometimes owner info is inside an 'owner' dict
    if not owner_username and isinstance(raw.get("owner"), dict):
        owner_username = raw.get("owner").get("username")
        owner_full_name = raw.get("owner").get("full_name")

    post_url = raw.get("url") or raw.get("postUrl")
    comments_count = raw.get("commentsCount") or raw.get("commentsCount")
    first_comment = raw.get("firstComment")
    likes_count = raw.get("likesCount") or raw.get("likes")
    posted_at = raw.get("timestamp") or raw.get("date")

    raw_json = Json(raw)

    return (
        post_id,
        caption,
        owner_full_name,
        owner_username,
        post_url,
        comments_count,
        first_comment,
        likes_count,
        posted_at,
        raw_json,
    )
    
# def transform_post(raw):
#     """
#     Transform one raw Apify Instagram post into a tuple that matches
#     the instagram_posts table.

#     Expected Apify keys (based on your screenshot):
#       - caption
#       - ownerFullName
#       - ownerUsername
#       - url
#       - commentsCount
#       - firstComment
#       - likesCount
#       - timestamp
#     """
#     post_id = raw.get("id") or raw.get("shortCode")  # fallback, just in case
#     caption = raw.get("caption")
#     owner_full_name = raw.get("ownerFullName")
#     owner_username = raw.get("ownerUsername")
#     post_url = raw.get("url")
#     comments_count = raw.get("commentsCount")
#     first_comment = raw.get("firstComment")
#     likes_count = raw.get("likesCount")
#     posted_at = raw.get("timestamp")

#     # IMPORTANT: wrap raw dict with Json() so psycopg2 can adapt it to JSONB
#     raw_json = Json(raw)

#     return (
#         post_id,
#         caption,
#         owner_full_name,
#         owner_username,
#         post_url,
#         comments_count,
#         first_comment,
#         likes_count,
#         posted_at,
#         raw_json,
#     )


def insert_posts(conn, posts):
    """
    Bulk insert Instagram posts into instagram_posts using execute_values.

    If the post_id already exists, we ignore that row (ON CONFLICT DO NOTHING).
    """
    rows = [transform_post(p) for p in posts]

    insert_sql = """
    INSERT INTO instagram_posts (
        post_id,
        caption,
        owner_full_name,
        owner_username,
        post_url,
        comments_count,
        first_comment,
        likes_count,
        posted_at,
        raw_json
    )
    VALUES %s
    ON CONFLICT (post_id) DO NOTHING;
    """

    print(f"[DB] Inserting {len(rows)} Instagram posts into instagram_posts...")
    with conn.cursor() as cur:
        execute_values(cur, insert_sql, rows)
    print("[DB] Insert complete.")
    
    # Also publish to Kafka if available
    if kafka_producer is not None:
        print(f"[KAFKA] Publishing {len(posts)} posts to instagram_posts_raw topic...")
        published_count = 0
        for post in posts:
            if publish_to_kafka(post):
                published_count += 1
        print(f"[KAFKA] Published {published_count}/{len(posts)} posts to Kafka.")


# -----------------------------------------------------------
# STEP 5: Main orchestration
# -----------------------------------------------------------

def main():
    """
    1. Connect to DB
    2. Ensure instagram_posts table exists
    3. Start Apify Instagram task
    4. Wait for completion
    5. Download dataset items
    6. Insert them into PostgreSQL
    """
    conn = get_db_connection()

    try:
        ensure_instagram_table_exists(conn)

        run_id = start_apify_task()
        run_data = wait_for_run_to_finish(run_id)
        dataset_id = run_data["defaultDatasetId"]

        items = fetch_dataset_items(dataset_id)

        insert_posts(conn, items)

        print("[MAIN] Instagram ingestion completed successfully.")

    finally:
        conn.close()
        print("[DB] Connection closed.")


if __name__ == "__main__":
    main()
