# Café Insights – Comprehensive Technical Documentation

A full-stack data analytics pipeline for monitoring café reviews and social media engagement. This system aggregates data from Google Maps and Instagram, processes it via batch and streaming pipelines, and visualizes insights on an interactive dashboard.

---

## 📋 Table of Contents

1. [System Architecture](#-system-architecture)
2. [Data Pipelines](#-data-pipelines)
3. [Module Reference](#-module-reference)
4. [Database Schema](#-database-schema)
5. [Workflows & Execution](#-workflows--execution)
6. [Setup & Configuration](#-setup--configuration)
7. [Troubleshooting](#-troubleshooting)

---

## 🏗️ System Architecture

The system follows a Lambda Architecture pattern, supporting both batch processing (for historical analysis) and stream processing (for real-time insights).

```mermaid
graph TB
    subgraph "Data Sources"
        A1[Google Maps]
        A2[Instagram]
    end
    
    subgraph "Ingestion Layer (Apify)"
        B1[Google Scraper]
        B2[Instagram Scraper]
    end
    
    subgraph "Storage Layer"
        C1[(PostgreSQL)]
        C2[Kafka Broker]
    end
    
    subgraph "Processing Layer"
        D1[Batch ETL (Pandas)]
        D2[Stream Consumer (Python/Kafka)]
        D3[Stream ETL (Flink - *Optional*)]
        D4[Batch Aggregation (Spark - *Optional*)]
    end
    
    subgraph "Presentation Layer"
        E1[Streamlit Dashboard]
    end
    
    A1 --> B1
    A2 --> B2
    B1 -->|JSON| C1
    B2 -->|JSON| C1
    B1 -->|JSON| C2
    B2 -->|JSON| C2
    
    C1 --> D1
    C2 --> D2
    C2 --> D3
    D3 --> D4
    
    D1 --> C1
    D2 --> C1
    
    C1 --> E1
```

### Key Technologies
-   **Language**: Python 3.9+ (Compatible with 3.14 via workarounds)
-   **Ingestion**: Apify (Cloud Scraping)
-   **Database**: PostgreSQL 15 (Dockerized)
-   **Streaming**: Apache Kafka 7.5 (Dockerized)
-   **Processing**:
    -   *Core*: Pandas, VADER Sentiment, Kafka-Python
    -   *Advanced*: Apache Flink, PySpark (Requires Python < 3.12)
-   **Visualization**: Streamlit, Plotly

---

## 🔄 Data Pipelines

### 1. Ingestion Pipeline
**Goal**: Fetch raw data from external sources and persist it.
-   **Google Reviews**: Fetches reviews via Apify Google Maps Scraper.
-   **Instagram Posts**: Fetches posts via Apify Instagram Scraper.
-   **Dual-Write**: Data is written to **PostgreSQL** (raw tables) AND published to **Kafka** topics (`google_reviews_raw`, `instagram_posts_raw`).

### 2. Batch Processing Pipeline
**Goal**: Cleanse and enrich historical data.
-   **Source**: Raw tables in PostgreSQL.
-   **Transformation**:
    -   Text cleaning (emoji removal, whitespace trimming).
    -   Sentiment Analysis (VADER): Computes `compound` score (-1 to 1) and labels (positive/neutral/negative).
    -   Feature Extraction: Word counts, hashtag extraction, engagement calculation (likes + comments).
-   **Destination**: Cleaned tables (`google_reviews_cleaned`, `instagram_posts_cleaned`) in PostgreSQL.

### 3. Streaming Pipeline
**Goal**: Real-time enrichment of new data.
-   **Source**: Kafka topics.
-   **Processing**:
    -   Consumes messages in real-time.
    -   Applies the same VADER sentiment logic as batch.
    -   Deduplicates based on ID.
-   **Destination**: Cleaned tables in PostgreSQL (for immediate dashboard availability).

---

## 📦 Module Reference

### `src/` Directory

| File | Purpose | Key Functions |
|------|---------|---------------|
| `ingest_google.py` | Orchestrates Google Maps scraping. | `start_apify_task()`, `fetch_dataset_items()`, `insert_reviews()`, `publish_to_kafka()` |
| `ingest_instagram.py` | Orchestrates Instagram scraping. | `transform_post()` (handles nested JSON), `insert_posts()` (with schema validation) |
| `cleanse_enrich.py` | **Batch ETL**. Processes all raw data in DB. | `process_google_reviews()`, `process_instagram_posts()`, `compute_sentiment()` |
| `cleanse_enrich_stream.py` | **Stream Consumer**. Real-time processing. | `KafkaConsumer` loop, `insert_cleaned_google()`, `insert_cleaned_instagram()` |
| `db.py` | Database utility. | `get_db_connection()`, loads `.env` config. |
| `flink_stream_reviews.py` | *Advanced* Flink streaming job. | `EnrichGoogleMap`, `DeduplicateById` (KeyedProcessFunction). *Requires Python 3.8-3.11* |
| `pyspark_weekly_metrics.py` | *Advanced* Spark batch job. | `spark.read.json()`, `groupBy("week")`, KPI aggregation. *Requires Python 3.8-3.11* |

### `dashboard/` Directory

| File | Purpose | Key Features |
|------|---------|--------------|
| `app.py` | Main Streamlit application. | Connection pooling, Plotly visualizations, Interactive filters (Date, Platform, Sentiment). |

---

## 🗄️ Database Schema

### Raw Tables
-   **`google_reviews`**: Stores raw JSON and basic fields from Apify.
-   **`instagram_posts`**: Stores raw JSON and post metadata.
    -   *Note*: Includes `owner_username` and `owner_full_name` extracted from nested objects.

### Cleaned Tables (Analytics Ready)
**`google_reviews_cleaned`**
-   `review_id` (PK), `author_name`, `rating`, `text`
-   `sentiment_compound` (Float), `sentiment_label` (Text)
-   `cleaned_text`, `word_count`, `review_age_days`

**`instagram_posts_cleaned`**
-   `post_id` (PK), `caption`, `owner_username`
-   `engagement_score` (Likes + Comments)
-   `sentiment_compound`, `sentiment_label`
-   `hashtags`, `mentions`

---

## ⚙️ Workflows & Execution

### Prerequisites
-   Docker Desktop installed and running.
-   Python 3.9+ installed.
-   `.env` file configured with Apify Token and DB credentials.

### 1. Start Infrastructure
```powershell
cd cafe-insights
docker compose up -d
# Verifies: cafe_insights_db, cafe_insights_kafka
```

### 2. Run Data Pipeline (Manual Mode)
*Note: Use manual commands if PowerShell scripts are blocked.*

**Step A: Ingest Data**
```powershell
# Set broker to localhost for external access
$env:KAFKA_BROKER="localhost:9092"
python src/ingest_google.py
python src/ingest_instagram.py
```

**Step B: Process Data**
-   **Option 1: Batch (Process everything once)**
    ```powershell
    python src/cleanse_enrich.py
    ```
-   **Option 2: Stream (Listen for new data)**
    ```powershell
    $env:KAFKA_BROKER="localhost:9092"
    python src/cleanse_enrich_stream.py
    ```

### 3. Launch Dashboard
```powershell
streamlit run dashboard/app.py
```
Access at: `http://localhost:8501`

---

## 🔧 Setup & Configuration

### Environment Variables (`cafe-insights/.env`)
```ini
# Database
DB_USER=cafe
DB_PASSWORD=cafe_pw
DB_HOST=localhost
DB_PORT=15432
DB_NAME=cafe_insights

# Apify
APIFY_TOKEN=your_token
APIFY_TASK_GMAPS=task_id
APIFY_TASK_IG=task_id

# Kafka
KAFKA_BROKER=localhost:9092  # Use 'kafka:9092' inside Docker
```

---

## ❓ Troubleshooting

### 1. Kafka Connection Failed (`NoBrokersAvailable`)
-   **Cause**: Scripts trying to connect to `kafka:9092` (Docker internal name) from your host machine.
-   **Fix**: Set environment variable `$env:KAFKA_BROKER="localhost:9092"` before running python scripts.

### 2. Python 3.14 Compatibility
-   **Issue**: `apache-flink` and `pyspark` libraries do not yet support Python 3.14.
-   **Workaround**: Use `src/cleanse_enrich_stream.py` (pure Python Kafka consumer) instead of Flink. It provides the same real-time enrichment functionality.

### 3. Database Schema Errors
-   **Issue**: `column "owner_username" of relation "instagram_posts" does not exist`.
-   **Fix**: The schema was updated. Drop the old table (`DROP TABLE instagram_posts CASCADE;`) and re-run `ingest_instagram.py` to recreate it correctly.

### 4. Streamlit `ModuleNotFoundError`
-   **Issue**: Missing dependencies.
-   **Fix**: `pip install streamlit plotly pandas sqlalchemy psycopg2-binary python-dotenv kafka-python vaderSentiment`
