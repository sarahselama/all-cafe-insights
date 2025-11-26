"""
Test PostgreSQL connection using environment variables from cafe-insights/.env.
"""

from dotenv import load_dotenv
from pathlib import Path
import os
import psycopg2

# -----------------------------------------------------------
# STEP 1: Explicitly load .env from cafe-insights/.env
# -----------------------------------------------------------

# __file__ points to ISIT312_project/src/db.py
BASE_DIR = Path(__file__).resolve().parent.parent   # -> ISIT312_project
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"      # -> ISIT312_project/cafe-insights/.env

print("Loading .env from:", ENV_PATH)
load_dotenv(dotenv_path=ENV_PATH)

# -----------------------------------------------------------
# STEP 2: Read DB settings
# -----------------------------------------------------------

DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")

print("DEBUG env values:")
print("  DB_USER     =", DB_USER)
print("  DB_HOST     =", DB_HOST)
print("  DB_PORT     =", DB_PORT)
print("  DB_NAME     =", DB_NAME)
print("  DB_PASSWORD is set? ->", DB_PASSWORD is not None)

print("Trying to connect to database:")
print(f"{DB_USER}@{DB_HOST}:{DB_PORT}/{DB_NAME}")

try:
    conn = psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
    )
    cur = conn.cursor()
    cur.execute("SELECT 1;")
    result = cur.fetchone()
    print("Connection OK, SELECT 1 returned:", result)

    cur.close()
    conn.close()
except Exception as e:
    print("Connection failed:")
    print(e)
