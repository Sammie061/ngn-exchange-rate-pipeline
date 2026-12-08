"""Shared settings. Every other script imports from here, so change things in ONE place."""
import os
from dotenv import load_dotenv

load_dotenv()

# --- Alpha Vantage API (leave the key empty to use the sample files instead) ------------
API_KEY = os.getenv("ALPHAVANTAGE_API_KEY", "")

# Alias so old code still works
ALPHA_VANTAGE_API_KEY = API_KEY
API_URL = "https://www.alphavantage.co/query"
ALPHA_VANTAGE_BASE_URL = API_URL


# FX pairs to pull 
# Format: (from_currency, to_currency)
FX_CURRENCY_PAIRS = [
    ("USD", "NGN"),
    ("EUR", "NGN"),
    ("GBP", "NGN"),
]

# Keep SYMBOLS for backwards compatibility if your extract.py still uses it
# This is just the "from" currencies
SYMBOLS = [pair[0] for pair in FX_CURRENCY_PAIRS]  # ["USD", "EUR", "GBP"]
TICKERS = SYMBOLS

# --- Folders (these paths are INSIDE the container) -----------------------
BRONZE_DIR = os.getenv("BRONZE_DIR", "data/bronze")
CLEAN_DATA_DIR = os.getenv("CLEAN_DATA_DIR", "data/processed")

# --- PostgreSQL (the host name "postgres-currencywatch" is the service name in docker-compose)
DB_HOST = os.getenv("DB_HOST", "postgres-currencywatch")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "currencywatch")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD")  # no default, comes from env

# Aliases for other scripts that use different names
POSTGRES_HOST = DB_HOST
POSTGRES_PORT = int(DB_PORT)
POSTGRES_DB = DB_NAME
POSTGRES_USER = DB_USER
POSTGRES_PASSWORD = DB_PASSWORD

JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
TABLE_NAME = "ngn_rates"