"""
CurrencyWatch - Load step
Reads processed Parquet -> stages rows in naira_rates_temp -> upserts into naira_rates.
Re-runs are safe: rows are matched on (base_currency, rate_date).
"""
import glob
import sys
from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession

from config import (
    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_DB,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
)

BASE_DIR = Path(__file__).resolve().parent.parent
PROCESSED_DIR = BASE_DIR / "data" / "processed"

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS naira_rates (
    id SERIAL PRIMARY KEY,
    base_currency VARCHAR(10) NOT NULL,
    rate_date DATE NOT NULL,
    ngn_rate NUMERIC(18, 2),
    eur_rate NUMERIC(18, 2),
    gbp_rate NUMERIC(18, 2),
    pair VARCHAR(20),
    naira_per_dollar NUMERIC(18, 2),
    dollar_per_naira NUMERIC(18, 6),
    fetched_at TIMESTAMP(0),
    transformed_at TIMESTAMP(0),
    source VARCHAR(50),
    loaded_at TIMESTAMP(0) DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (base_currency, rate_date)
);
"""

UPSERT_SQL = """
INSERT INTO naira_rates (
    base_currency, rate_date, ngn_rate, eur_rate, gbp_rate,
    pair, naira_per_dollar, dollar_per_naira,
    fetched_at, transformed_at, source
)
SELECT
    base_currency,
    rate_date,
    MAX(CASE WHEN currency = 'NGN' THEN rate END) AS ngn_rate,
    MAX(CASE WHEN currency = 'NGN' THEN rate END)
        / NULLIF(MAX(CASE WHEN currency = 'EUR' THEN rate END), 0) AS eur_rate,
    MAX(CASE WHEN currency = 'NGN' THEN rate END)
        / NULLIF(MAX(CASE WHEN currency = 'GBP' THEN rate END), 0) AS gbp_rate,
    base_currency || '/NGN' AS pair,
    MAX(CASE WHEN currency = 'NGN' THEN rate END)
        / NULLIF(MAX(CASE WHEN currency = 'USD' THEN rate END), 0) AS naira_per_dollar,
    MAX(CASE WHEN currency = 'USD' THEN rate END)
        / NULLIF(MAX(CASE WHEN currency = 'NGN' THEN rate END), 0) AS dollar_per_naira,
    MAX(transformed_at) AS fetched_at,
    MAX(transformed_at) AS transformed_at,
    MAX(source) AS source
FROM naira_rates_temp
GROUP BY base_currency, rate_date
ON CONFLICT (base_currency, rate_date) DO UPDATE SET
    ngn_rate         = EXCLUDED.ngn_rate,
    eur_rate         = EXCLUDED.eur_rate,
    gbp_rate         = EXCLUDED.gbp_rate,
    pair             = EXCLUDED.pair,
    naira_per_dollar = EXCLUDED.naira_per_dollar,
    dollar_per_naira = EXCLUDED.dollar_per_naira,
    fetched_at       = EXCLUDED.fetched_at,
    transformed_at   = EXCLUDED.transformed_at,
    source           = EXCLUDED.source,
    loaded_at        = CURRENT_TIMESTAMP;
"""


def get_conn():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def get_spark():
    return (
        SparkSession.builder
        .appName("CurrencyWatch-Load")
        .master("local[*]")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def jdbc_url():
    return f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def jdbc_properties():
    return {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver",
    }


def ensure_table():
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_SQL)
        conn.commit()
        print("Table naira_rates ready")
    finally:
        conn.close()


def load_file(spark, parquet_path):
    print(f"Loading: {parquet_path}")
    df = spark.read.parquet(parquet_path)
    row_count = df.count()
    print(f"Rows to load: {row_count}")

    if row_count == 0:
        raise ValueError(f"No rows in {parquet_path}")

    # Step 1: stage the long-format rows
    df.write.jdbc(
        url=jdbc_url(),
        table="naira_rates_temp",
        mode="overwrite",
        properties=jdbc_properties(),
    )

    # Step 2: pivot and upsert into the main table
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(UPSERT_SQL)
        conn.commit()
        print("Upserted into naira_rates")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main():
    files = glob.glob(f"{PROCESSED_DIR}/*.parquet")
    if not files:
        print("No processed files found. Run transform.py first.")
        sys.exit(1)

    ensure_table()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        for f in files:
            load_file(spark, f)
    finally:
        spark.stop()

    print("LOAD COMPLETE: all data is in PostgreSQL")


if __name__ == "__main__":
    main()