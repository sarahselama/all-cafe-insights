"""
Cleanse and enrich Google Reviews and Instagram Posts.

Pipeline:
1) Load configuration from cafe-insights/.env
2) Connect to PostgreSQL
3) Read raw tables:
      - google_reviews
      - instagram_posts
4) Clean & enrich using pandas + VADER sentiment:
      - text cleaning (emoji removal, trimming)
      - word / character counts
      - length buckets
      - sentiment score + label
      - review/post age in days
      - engagement score (Instagram)
      - hashtag / mention extraction (Instagram)
5) Write enriched data into:
      - google_reviews_cleaned
      - instagram_posts_cleaned
"""

from pathlib import Path
from dotenv import load_dotenv
import os
import re
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values, Json
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer


# -----------------------------------------------------------
# STEP 1: Load environment variables from cafe-insights/.env
# -----------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent  # ISIT312_project
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"

print(f"[CONFIG] Loading .env from: {ENV_PATH}")
load_dotenv(dotenv_path=ENV_PATH)

DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")


# -----------------------------------------------------------
# STEP 2: Database connection helper
# -----------------------------------------------------------

def get_db_connection():
    """
    Create a psycopg2 connection using .env credentials.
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


# -----------------------------------------------------------
# STEP 3: Text utilities (emoji removal, sentiment, hashtags)
# -----------------------------------------------------------

# Simple emoji removal pattern (not perfect, but good enough for project)
EMOJI_PATTERN = re.compile(
    "["  # opening bracket for character class
    u"\U0001F600-\U0001F64F"  # emoticons
    u"\U0001F300-\U0001F5FF"  # symbols & pictographs
    u"\U0001F680-\U0001F6FF"  # transport & map
    u"\U0001F1E0-\U0001F1FF"  # flags
    "]+",
    flags=re.UNICODE,
)

HASHTAG_PATTERN = re.compile(r"#\w+")
MENTION_PATTERN = re.compile(r"@\w+")

analyzer = SentimentIntensityAnalyzer()


def remove_emojis(text: str) -> str:
    if not isinstance(text, str):
        return text
    return EMOJI_PATTERN.sub("", text)


def compute_sentiment(text: str):
    """
    Use VADER to compute compound score and map to a label.
    Returns: (compound_score: float, label: str)
    """
    if not isinstance(text, str) or not text.strip():
        return 0.0, "neutral"

    score = analyzer.polarity_scores(text)["compound"]
    if score >= 0.05:
        label = "positive"
    elif score <= -0.05:
        label = "negative"
    else:
        label = "neutral"
    return score, label


def extract_hashtags(text: str) -> str:
    if not isinstance(text, str):
        return ""
    tags = HASHTAG_PATTERN.findall(text)
    # store as space-separated string for simplicity
    return " ".join(tags)


def extract_mentions(text: str) -> str:
    if not isinstance(text, str):
        return ""
    mentions = MENTION_PATTERN.findall(text)
    return " ".join(mentions)


def current_utc_date():
    # For age calculations
    return datetime.now(timezone.utc)


# -----------------------------------------------------------
# STEP 4: Google Reviews – cleanse & enrich
# -----------------------------------------------------------

def process_google_reviews(conn):
    print("\n[GOOGLE] Loading raw reviews...")
    df = pd.read_sql("SELECT * FROM google_reviews;", conn)

    if df.empty:
        print("[GOOGLE] No data found in google_reviews. Skipping.")
        return

    # Ensure expected columns exist
    expected_cols = [
        "review_id",
        "author_name",
        "rating",
        "text",
        "published_at",
        "place_name",
        "place_url",
        "raw_json",
    ]
    for col in expected_cols:
        if col not in df.columns:
            print(f"[GOOGLE][WARN] Column '{col}' not found in google_reviews. Creating empty column.")
            df[col] = None

    # Drop rows where review_id is missing (should always exist)
    df = df.dropna(subset=["review_id"]).copy()

    # Convert published_at to datetime
    df["published_at"] = pd.to_datetime(df["published_at"], errors="coerce", utc=True)

    # Clean text (strip, remove emojis)
    df["text"] = df["text"].fillna("").astype(str)
    df["cleaned_text"] = df["text"].apply(lambda t: remove_emojis(t).strip())

    # Word & character counts
    df["word_count"] = df["cleaned_text"].apply(lambda t: len(t.split()) if t else 0)
    df["char_length"] = df["cleaned_text"].apply(lambda t: len(t) if t else 0)

    # Length bucket based on word count
    def length_bucket(words):
        if words <= 20:
            return "short"
        elif words <= 60:
            return "medium"
        else:
            return "long"

    df["length_bucket"] = df["word_count"].apply(length_bucket)

    # Rating normalization (as float 1–5)
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce")
    df["rating_normalized"] = df["rating"].clip(lower=1, upper=5)

    # Review age in days (if published_at available)
    now = current_utc_date()
    df["review_age_days"] = (
        (now - df["published_at"]).dt.days.replace({np.nan: None})
        if df["published_at"].notna().any()
        else None
    )

    # Sentiment using VADER (on cleaned_text)
    sentiments = df["cleaned_text"].apply(compute_sentiment)
    df["sentiment_compound"] = sentiments.apply(lambda x: x[0])
    df["sentiment_label"] = sentiments.apply(lambda x: x[1])

    # Prepare target table
    create_sql = """
    CREATE TABLE IF NOT EXISTS google_reviews_cleaned (
        id SERIAL PRIMARY KEY,
        review_id TEXT UNIQUE,
        author_name TEXT,
        rating INTEGER,
        rating_normalized NUMERIC,
        text TEXT,
        cleaned_text TEXT,
        word_count INTEGER,
        char_length INTEGER,
        length_bucket TEXT,
        published_at TIMESTAMPTZ,
        review_age_days INTEGER,
        place_name TEXT,
        place_url TEXT,
        sentiment_compound NUMERIC,
        sentiment_label TEXT,
        raw_json JSONB
    );
    """

    insert_sql = """
    INSERT INTO google_reviews_cleaned (
        review_id,
        author_name,
        rating,
        rating_normalized,
        text,
        cleaned_text,
        word_count,
        char_length,
        length_bucket,
        published_at,
        review_age_days,
        place_name,
        place_url,
        sentiment_compound,
        sentiment_label,
        raw_json
    )
    VALUES %s
    ON CONFLICT (review_id) DO UPDATE SET
        author_name = EXCLUDED.author_name,
        rating = EXCLUDED.rating,
        rating_normalized = EXCLUDED.rating_normalized,
        text = EXCLUDED.text,
        cleaned_text = EXCLUDED.cleaned_text,
        word_count = EXCLUDED.word_count,
        char_length = EXCLUDED.char_length,
        length_bucket = EXCLUDED.length_bucket,
        published_at = EXCLUDED.published_at,
        review_age_days = EXCLUDED.review_age_days,
        place_name = EXCLUDED.place_name,
        place_url = EXCLUDED.place_url,
        sentiment_compound = EXCLUDED.sentiment_compound,
        sentiment_label = EXCLUDED.sentiment_label,
        raw_json = EXCLUDED.raw_json;
    """

    rows = [
        (
            row["review_id"],
            row["author_name"],
            int(row["rating"]) if not pd.isna(row["rating"]) else None,
            float(row["rating_normalized"]) if not pd.isna(row["rating_normalized"]) else None,
            row["text"],
            row["cleaned_text"],
            int(row["word_count"]) if not pd.isna(row["word_count"]) else 0,
            int(row["char_length"]) if not pd.isna(row["char_length"]) else 0,
            row["length_bucket"],
            row["published_at"].to_pydatetime() if pd.notna(row["published_at"]) else None,
            int(row["review_age_days"]) if not pd.isna(row["review_age_days"]) else None,
            row["place_name"],
            row["place_url"],
            float(row["sentiment_compound"]) if not pd.isna(row["sentiment_compound"]) else 0.0,
            row["sentiment_label"],
            Json(row["raw_json"]) if isinstance(row["raw_json"], dict) else row["raw_json"],
        )
        for _, row in df.iterrows()
    ]

    with conn.cursor() as cur:
        print("[GOOGLE] Creating google_reviews_cleaned table if needed...")
        cur.execute(create_sql)
        print("[GOOGLE] Truncating google_reviews_cleaned...")
        cur.execute("TRUNCATE TABLE google_reviews_cleaned;")
        print(f"[GOOGLE] Inserting {len(rows)} cleaned reviews...")
        execute_values(cur, insert_sql, rows)

    print("[GOOGLE] Cleaning + enrichment complete.")


# -----------------------------------------------------------
# STEP 5: Instagram Posts – cleanse & enrich
# -----------------------------------------------------------

def process_instagram_posts(conn):
    print("\n[INSTAGRAM] Loading raw posts...")
    df = pd.read_sql("SELECT * FROM instagram_posts;", conn)

    if df.empty:
        print("[INSTAGRAM] No data found in instagram_posts. Skipping.")
        return

    expected_cols = [
        "post_id",
        "caption",
        "owner_full_name",
        "author",
        "post_url",
        "comments_count",
        "first_comment",
        "likes_count",
        "posted_at",
        "raw_json",
    ]
    for col in expected_cols:
        if col not in df.columns:
            print(f"[INSTAGRAM][WARN] Column '{col}' not found in instagram_posts. Creating empty column.")
            df[col] = None

    df = df.dropna(subset=["post_id"]).copy()

    # Convert posted_at to datetime
    df["posted_at"] = pd.to_datetime(df["posted_at"], errors="coerce", utc=True)

    # Clean caption text
    df["caption"] = df["caption"].fillna("").astype(str)
    df["caption_clean"] = df["caption"].apply(lambda t: remove_emojis(t).strip())

    # Word / char counts
    df["caption_word_count"] = df["caption_clean"].apply(lambda t: len(t.split()) if t else 0)
    df["caption_char_length"] = df["caption_clean"].apply(lambda t: len(t) if t else 0)

    # Hashtags & mentions
    df["hashtags"] = df["caption"].apply(extract_hashtags)
    df["mentions"] = df["caption"].apply(extract_mentions)

    # Engagement score = likes + comments
    df["likes_count"] = pd.to_numeric(df["likes_count"], errors="coerce").fillna(0).astype(int)
    df["comments_count"] = pd.to_numeric(df["comments_count"], errors="coerce").fillna(0).astype(int)
    df["engagement_score"] = df["likes_count"] + df["comments_count"]

    # Post age in days
    now = current_utc_date()
    df["post_age_days"] = (
        (now - df["posted_at"]).dt.days.replace({np.nan: None})
        if df["posted_at"].notna().any()
        else None
    )

    # Sentiment on caption_clean
    sentiments = df["caption_clean"].apply(compute_sentiment)
    df["sentiment_compound"] = sentiments.apply(lambda x: x[0])
    df["sentiment_label"] = sentiments.apply(lambda x: x[1])

    # Very simple "account type" heuristic from raw_json if available
    def infer_account_type(raw):
        try:
            if isinstance(raw, dict):
                if raw.get("isBusinessAccount"):
                    return "business"
                if raw.get("is_private"):
                    return "personal"
        except Exception:
            pass
        return "unknown"

    df["account_type"] = df["raw_json"].apply(infer_account_type)

    # Prepare target table
    create_sql = """
    CREATE TABLE IF NOT EXISTS instagram_posts_cleaned (
        id SERIAL PRIMARY KEY,
        post_id TEXT UNIQUE,
        caption TEXT,
        caption_clean TEXT,
        caption_word_count INTEGER,
        caption_char_length INTEGER,
        hashtags TEXT,
        mentions TEXT,
        owner_full_name TEXT,
        author TEXT,
        post_url TEXT,
        comments_count INTEGER,
        likes_count INTEGER,
        engagement_score INTEGER,
        posted_at TIMESTAMPTZ,
        post_age_days INTEGER,
        sentiment_compound NUMERIC,
        sentiment_label TEXT,
        account_type TEXT,
        first_comment TEXT,
        raw_json JSONB
    );
    """

    insert_sql = """
    INSERT INTO instagram_posts_cleaned (
        post_id,
        caption,
        caption_clean,
        caption_word_count,
        caption_char_length,
        hashtags,
        mentions,
        owner_full_name,
        author,
        post_url,
        comments_count,
        likes_count,
        engagement_score,
        posted_at,
        post_age_days,
        sentiment_compound,
        sentiment_label,
        account_type,
        first_comment,
        raw_json
    )
    VALUES %s
    ON CONFLICT (post_id) DO UPDATE SET
        caption = EXCLUDED.caption,
        caption_clean = EXCLUDED.caption_clean,
        caption_word_count = EXCLUDED.caption_word_count,
        caption_char_length = EXCLUDED.caption_char_length,
        hashtags = EXCLUDED.hashtags,
        mentions = EXCLUDED.mentions,
        owner_full_name = EXCLUDED.owner_full_name,
        author = EXCLUDED.author,
        post_url = EXCLUDED.post_url,
        comments_count = EXCLUDED.comments_count,
        likes_count = EXCLUDED.likes_count,
        engagement_score = EXCLUDED.engagement_score,
        posted_at = EXCLUDED.posted_at,
        post_age_days = EXCLUDED.post_age_days,
        sentiment_compound = EXCLUDED.sentiment_compound,
        sentiment_label = EXCLUDED.sentiment_label,
        account_type = EXCLUDED.account_type,
        first_comment = EXCLUDED.first_comment,
        raw_json = EXCLUDED.raw_json;
    """

    rows = [
        (
            row["post_id"],
            row["caption"],
            row["caption_clean"],
            int(row["caption_word_count"]) if not pd.isna(row["caption_word_count"]) else 0,
            int(row["caption_char_length"]) if not pd.isna(row["caption_char_length"]) else 0,
            row["hashtags"],
            row["mentions"],
            row["owner_full_name"],
            row["author"],
            row["post_url"],
            int(row["comments_count"]) if not pd.isna(row["comments_count"]) else 0,
            int(row["likes_count"]) if not pd.isna(row["likes_count"]) else 0,
            int(row["engagement_score"]) if not pd.isna(row["engagement_score"]) else 0,
            row["posted_at"].to_pydatetime() if pd.notna(row["posted_at"]) else None,
            int(row["post_age_days"]) if not pd.isna(row["post_age_days"]) else None,
            float(row["sentiment_compound"]) if not pd.isna(row["sentiment_compound"]) else 0.0,
            row["sentiment_label"],
            row["account_type"],
            row["first_comment"],
            Json(row["raw_json"]) if isinstance(row["raw_json"], dict) else row["raw_json"],
        )
        for _, row in df.iterrows()
    ]

    with conn.cursor() as cur:
        print("[INSTAGRAM] Creating instagram_posts_cleaned table if needed...")
        cur.execute(create_sql)
        print("[INSTAGRAM] Truncating instagram_posts_cleaned...")
        cur.execute("TRUNCATE TABLE instagram_posts_cleaned;")
        print(f"[INSTAGRAM] Inserting {len(rows)} cleaned posts...")
        execute_values(cur, insert_sql, rows)

    print("[INSTAGRAM] Cleaning + enrichment complete.")


# -----------------------------------------------------------
# STEP 6: Main orchestration
# -----------------------------------------------------------

def main():
    conn = get_db_connection()
    try:
        process_google_reviews(conn)
        process_instagram_posts(conn)
        print("\n[MAIN] Cleanse + enrich pipeline finished successfully.")
    finally:
        conn.close()
        print("[DB] Connection closed.")


if __name__ == "__main__":
    main()