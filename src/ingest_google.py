"""
Ingest Google Maps reviews from Apify into PostgreSQL.

This script performs the following high-level steps:

1. Load configuration values from cafe-insights/.env
   - Database connection settings (DB_HOST, DB_PORT, etc.)
   - Apify token and Google Maps reviews Task ID

2. Trigger the Apify task that scrapes Google Maps reviews for
   All. café and competitors.

3. Poll the Apify API until the task run finishes (SUCCEEDED or FAILED).

4. Download the resulting dataset as JSON.

5. Ensure a target table exists in PostgreSQL to store the reviews.

6. Insert the reviews into PostgreSQL, avoiding duplicates based on
   a unique review identifier.

This script is written to be easy to follow for beginners:
- every block is explained
- variable names are descriptive
- each step is kept as a small, focused function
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

# __file__ points to this script, e.g. ISIT312_project/src/ingest_google.py
# .parent           -> src
# .parent.parent    -> ISIT312_project (project root)
BASE_DIR = Path(__file__).resolve().parent.parent

# We keep .env inside the cafe-insights folder to group infra files together
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"

print(f"[CONFIG] Loading .env from: {ENV_PATH}")
load_dotenv(dotenv_path=ENV_PATH)

# Read Apify configuration from the environment
APIFY_TOKEN = os.getenv("APIFY_TOKEN")
APIFY_TASK_GMAPS = os.getenv("APIFY_TASK_GMAPS")

# Read database configuration from the environment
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
        acks=1,  # Wait for leader acknowledgment
        retries=3
    )
    print(f"[KAFKA] Connected to broker: {KAFKA_BROKER}")
except Exception as e:
    kafka_producer = None
    print(f"[KAFKA] Warning: Could not connect to Kafka broker: {e}")
    print("[KAFKA] Continuing with PostgreSQL-only mode...")


# -----------------------------------------------------------
# STEP 2: Helper function to connect to the PostgreSQL database
# -----------------------------------------------------------

def get_db_connection():
    """
    Establish a connection to the PostgreSQL database using the
    credentials from the .env file.

    Returns:
        psycopg2 connection object

    Raises:
        psycopg2.Error if the connection fails
    """
    print(f"[DB] Connecting to {DB_USER}@{DB_HOST}:{DB_PORT}/{DB_NAME}")
    conn = psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
    )
    conn.autocommit = True  # simpler for a small project
    return conn


def publish_to_kafka(review, topic="google_reviews_raw"):
    """
    Publish a review to Kafka topic.
    
    Args:
        review (dict): review data as dictionary
        topic (str): Kafka topic name
    
    Returns:
        bool: True if successful, False otherwise
    """
    if kafka_producer is None:
        return False
    
    try:
        future = kafka_producer.send(topic, review)
        kafka_producer.flush(timeout=2)  # Wait up to 2 seconds
        return True
    except KafkaError as e:
        print(f"[KAFKA] Error publishing to {topic}: {e}")
        return False


# -----------------------------------------------------------
# STEP 3: Functions to interact with the Apify API
# -----------------------------------------------------------

def start_apify_task():
    """
    Trigger a Google Maps Reviews scraper Task on Apify.

    We assume:
    - The task is already configured in the Apify UI with the correct
      places / locations / URLs.
    - Task ID is given by the APIFY_TASK_GMAPS env variable.

    Returns:
        run_id (str): identifier of the started run
    """
    if not APIFY_TOKEN or not APIFY_TASK_GMAPS:
        raise RuntimeError("APIFY_TOKEN or APIFY_TASK_GMAPS not set in .env")

    # Apify API endpoint for starting a task run
    url = f"https://api.apify.com/v2/actor-tasks/{APIFY_TASK_GMAPS}/runs"

    # token is passed as a query parameter
    params = {"token": APIFY_TOKEN}

    print(f"[APIFY] Starting task: {APIFY_TASK_GMAPS}")
    response = requests.post(url, params=params)
    response.raise_for_status()  # raise an error if status code is not 2xx

    data = response.json()
    run_id = data["data"]["id"]
    print(f"[APIFY] Task started, run id = {run_id}")
    return run_id


def wait_for_run_to_finish(run_id, poll_interval=5):
    """
    Poll the Apify run status until it reaches a final state.

    Args:
        run_id (str): the ID of the run started by start_apify_task()
        poll_interval (int): how many seconds to sleep between checks

    Returns:
        dict: JSON metadata for the completed run

    Raises:
        RuntimeError if the run finishes with FAILED or ABORTED
    """
    status_url = f"https://api.apify.com/v2/actor-runs/{run_id}"
    params = {"token": APIFY_TOKEN}

    print("[APIFY] Waiting for run to finish...")
    final_states = {"SUCCEEDED", "FAILED", "ABORTED"}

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
        raise RuntimeError(f"Apify run ended with status = {status}")

    print("[APIFY] Run succeeded.")
    return data


def fetch_dataset_items(dataset_id):
    """
    Download all items (rows) from an Apify dataset as JSON.

    Args:
        dataset_id (str): ID of the dataset produced by the Apify run

    Returns:
        list[dict]: list of review objects
    """
    items_url = f"https://api.apify.com/v2/datasets/{dataset_id}/items"
    params = {
        "token": APIFY_TOKEN,
        "clean": "true",      # return clean JSON (no Apify metadata)
        "format": "json"
    }

    print(f"[APIFY] Downloading dataset items for dataset {dataset_id}")
    resp = requests.get(items_url, params=params)
    resp.raise_for_status()
    items = resp.json()
    print(f"[APIFY] Retrieved {len(items)} reviews.")
    return items


# -----------------------------------------------------------
# STEP 4: Database table creation and insertion logic
# -----------------------------------------------------------

def ensure_reviews_table_exists(conn):
    """
    Create the google_reviews table if it does not already exist.

    Simplified schema:
    - id: internal serial primary key
    - review_id: unique id from Apify / Google (text)
    - author_name: name of reviewer
    - rating: star rating (0–5)
    - text: review text
    - published_at: when the review was created (as text or timestamp)
    - place_name: name of the café / location
    - place_url: Google Maps URL
    - raw_json: full JSON record stored as JSONB for transparency
    """
    create_sql = """
    CREATE TABLE IF NOT EXISTS google_reviews (
        id SERIAL PRIMARY KEY,
        review_id TEXT UNIQUE,
        author_name TEXT,
        rating INTEGER,
        text TEXT,
        published_at TEXT,
        place_name TEXT,
        place_url TEXT,
        raw_json JSONB
    );
    """
    with conn.cursor() as cur:
        print("[DB] Ensuring table google_reviews exists...")
        cur.execute(create_sql)


# def transform_review(raw):
#     """
#     Map a raw Apify review JSON object into a tuple matching the DB schema.

#     The exact field names depend on the actor used.
#     Below is a common structure for Google Maps Reviews scrapers.

#     Args:
#         raw (dict): one review item from Apify dataset

#     Returns:
#         tuple: (review_id, author_name, rating, text, published_at,
#                 place_name, place_url, raw_json)
#     """
#     # Gracefully handle missing keys with .get()
#     review_id = raw.get("reviewId") or raw.get("id")
#     author_name = raw.get("userName") or raw.get("authorName")
#     rating = raw.get("rating")
#     text = raw.get("text") or raw.get("reviewText")
#     published_at = raw.get("time") or raw.get("publishedAt")

#     place_name = raw.get("title") or raw.get("placeName")
#     place_url = raw.get("url") or raw.get("placeUrl")

#     # Wrap the full JSON dict in Json(...) so psycopg2 can store it in JSONB
#     raw_json = Json(raw)

#     return (
#         review_id,
#         author_name,
#         rating,
#         text,
#         published_at,
#         place_name,
#         place_url,
#         raw_json,
#     )

def transform_review(raw):
    """
    Map raw Apify review to DB schema with better fallback keys.
    """
    # 1. Review ID
    review_id = raw.get("reviewId") or raw.get("id") or raw.get("dataId")
    
    # 2. Author Name (Check 'name', 'userName', 'reviewerName')
    author_name = raw.get("name") or raw.get("userName") or raw.get("authorName") or raw.get("reviewerName")
    
    # 3. Rating (Check 'stars', 'rating', 'reviewRating')
    rating = raw.get("stars") or raw.get("rating") or raw.get("reviewRating")
    
    # 4. Text
    text = raw.get("text") or raw.get("reviewText") or raw.get("content")
    
    # 5. Date (Check 'publishedAtDate', 'date', 'time', 'timestamp')
    published_at = raw.get("publishedAtDate") or raw.get("date") or raw.get("time") or raw.get("publishedAt")

    # 6. Place Info
    place_name = raw.get("title") or raw.get("placeName") or raw.get("locationName")
    place_url = raw.get("url") or raw.get("placeUrl") or raw.get("googleMapsUrl")

    # Wrap for JSONB
    raw_json = Json(raw)

    return (
        review_id,
        author_name,
        rating,
        text,
        published_at,
        place_name,
        place_url,
        raw_json,
    )

def insert_reviews(conn, reviews):
    """
    Insert a list of review records into the google_reviews table.

    - Uses execute_values for efficient bulk insert.
    - Uses ON CONFLICT to avoid inserting duplicates (same review_id).

    Args:
        conn: psycopg2 connection
        reviews (list[dict]): raw Apify review items
    """
    if not reviews:
        print("[DB] No reviews to insert.")
        return

    # Transform each raw dict into a tuple matching our columns
    rows = [transform_review(r) for r in reviews]

    insert_sql = """
    INSERT INTO google_reviews (
        review_id,
        author_name,
        rating,
        text,
        published_at,
        place_name,
        place_url,
        raw_json
    )
    VALUES %s
    ON CONFLICT (review_id) DO NOTHING;
    """

    print(f"[DB] Inserting {len(rows)} reviews into google_reviews...")
    with conn.cursor() as cur:
        execute_values(cur, insert_sql, rows)
    print("[DB] Insert complete.")
    
    # Also publish to Kafka if available
    if kafka_producer is not None:
        print(f"[KAFKA] Publishing {len(reviews)} reviews to google_reviews_raw topic...")
        published_count = 0
        for review in reviews:
            if publish_to_kafka(review):
                published_count += 1
        print(f"[KAFKA] Published {published_count}/{len(reviews)} reviews to Kafka.")


# -----------------------------------------------------------
# STEP 5: Main orchestration function
# -----------------------------------------------------------

def main():
    """
    Orchestrate the full ingestion flow:

    1. Connect to PostgreSQL
    2. Ensure the target table exists
    3. Trigger Apify task for Google reviews
    4. Poll until it finishes
    5. Download the dataset items
    6. Insert them into PostgreSQL
    """
    # 1. Connect to DB
    conn = get_db_connection()

    try:
        # 2. Ensure table exists
        ensure_reviews_table_exists(conn)

        # 3. Start Apify task
        run_id = start_apify_task()

        # 4. Wait until completed
        run_data = wait_for_run_to_finish(run_id)
        dataset_id = run_data["defaultDatasetId"]

        # 5. Fetch the dataset items
        items = fetch_dataset_items(dataset_id)

        # 6. Insert into DB
        insert_reviews(conn, items)

        print("[MAIN] Google reviews ingestion completed successfully.")

    finally:
        # Always close DB connection
        conn.close()
        print("[DB] Connection closed.")


if __name__ == "__main__":
    main()
