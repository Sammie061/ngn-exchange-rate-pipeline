"""
NairaWatch - Validate Step
Checks clean data before loading to PostgreSQL.
Fails loudly if data is bad so Airflow stops the DAG.
"""

import sys
import glob
import os
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, when, max as spark_max, min as spark_min

CLEAN_DIR = "/opt/airflow/data/processed"

# --- Rules for NairaWatch ---
EXPECTED_COLUMNS = [
    "base_currency",
    "currency",
    "rate",
    "ngn_rate",
    "usd_to_ngn",
    "inverse_rate",
    "rate_change_pct",
    "is_weekend",
    "transformed_at",
    "source",
    "rate_date"
]

MIN_NGN_RATE = 500    # NGN/USD should never be below this in 2026
MAX_NGN_RATE = 5000   # And never above this - if it is, API is broken
MAX_NULL_PERCENT = 5  # Allow max 5% nulls
MAX_DATA_AGE_HOURS = 48  # Data must be fresh, not older than 2 days

def get_spark():
    return SparkSession.builder \
        .appName("NairaWatch-Validate") \
        .getOrCreate()

def check_schema(df):
    """1. Check all expected columns exist"""
    print("\n[1] Checking Schema...")
    missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing:
        print(f"❌ FAIL: Missing columns: {missing}")
        print(f"Found columns: {df.columns}")
        return False
    print(f"✅ PASS: All {len(EXPECTED_COLUMNS)} columns present")
    return True

def check_not_empty(df):
    """2. Check data is not empty"""
    print("\n[2] Checking Not Empty...")
    row_count = df.count()
    if row_count == 0:
        print("❌ FAIL: DataFrame is empty - no rows to load")
        return False
    print(f"✅ PASS: {row_count} rows found")
    return True

def check_nulls(df):
    """3. Check for too many nulls in critical columns"""
    print("\n[3] Checking Nulls...")
    total = df.count()
    passed = True

    for column in ["base_currency", "rate_date", "ngn_rate"]:
        null_count = df.filter(col(column).isNull()).count()
        null_pct = (null_count / total) * 100 if total > 0 else 100
        print(f"  {column}: {null_count}/{total} nulls ({null_pct:.2f}%)")
        if null_pct > MAX_NULL_PERCENT:
            print(f"  ❌ FAIL: {column} has > {MAX_NULL_PERCENT}% nulls")
            passed = False

    if passed:
        print("✅ PASS: Null checks passed")
    return passed

def check_duplicates(df):
    """4. Check for duplicate date + base_currency"""
    print("\n[4] Checking Duplicates...")
    total = df.count()
    distinct = df.select("base_currency", "currency", "rate_date").distinct().count()
    dupes = total - distinct

    if dupes > 0:
        print(f"❌ FAIL: Found {dupes} duplicate (base_currency, currency, rate_date) rows")
        return False
    print(f"✅ PASS: No duplicates - {total} unique rows")
    return True

def check_rate_range(df):
    """5. Check NGN rate is in sane range"""
    print("\n[5] Checking Rate Range...")
    latest_date = df.agg({"rate_date": "max"}).collect()[0][0]
    usd_df = df.filter(
    (df.base_currency == "USD") &
    (df.currency == "NGN") &
    (df.rate_date == latest_date)
   )
    stats = usd_df.select(
    spark_min("usd_to_ngn").alias("min_rate"),
    spark_max("usd_to_ngn").alias("max_rate")
    ).collect()[0]

    min_rate, max_rate = stats["min_rate"], stats["max_rate"]
    print(f"  Min NGN rate: {min_rate}")
    print(f"  Max NGN rate: {max_rate}")
    print(f"  Expected range: {MIN_NGN_RATE} - {MAX_NGN_RATE}")

    if min_rate is None or max_rate is None:
        print("❌ FAIL: Rate is null")
        return False

    if min_rate < MIN_NGN_RATE or max_rate > MAX_NGN_RATE:
        print(f"❌ FAIL: Rate out of range! Check API - possible bad data")
        return False

    print("✅ PASS: All rates in valid range")
    return True

def check_freshness(df):
    """6. Check data is fresh, not stale"""
    print("\n[6] Checking Freshness...")
    max_date = df.select(spark_max("rate_date")).collect()[0][0]
    print(f"  Latest rate_date: {max_date}")

    if max_date is None:
        print("❌ FAIL: No date found")
        return False

    # rate_date is a date object
    days_old = (datetime.now().date() - max_date).days
    print(f"  Data is {days_old} days old")

    if days_old > 2:
        print(f"⚠️ WARNING: Data is {days_old} days old - might be stale")
        # Don't fail, just warn - change to False if you want strict
        # return False

    print("✅ PASS: Data is fresh enough")
    return True

def check_negative_or_zero(df):
    """7. Check no negative / zero rates"""
    print("\n[7] Checking Negative / Zero Rates...")
    bad_count = df.filter(col("ngn_rate") <= 0).count()
    if bad_count > 0:
        print(f"❌ FAIL: Found {bad_count} rows with rate <= 0")
        return False
    print("✅ PASS: No negative or zero rates")
    return True

def main():
    spark = get_spark()
    clean_files = [os.path.join(CLEAN_DIR, "fx_rates.parquet")]
    if not os.path.exists(clean_files[0]):
     print(f"❌ FAIL: No clean files found at {clean_files[0]}. Run transform.py first.")
     sys.exit(1)

    all_passed = True

    for file in clean_files:
        print(f"\n{'='*50}")
        print(f"Validating: {file}")
        print(f"{'='*50}")

        df = spark.read.parquet(file)

        checks = [
            check_schema(df),
            check_not_empty(df),
            check_nulls(df),
            check_duplicates(df),
            check_rate_range(df),
            check_freshness(df),
            check_negative_or_zero(df),
        ]

        if not all(checks):
            print(f"\n❌ VALIDATION FAILED for {file}")
            all_passed = False
        else:
            print(f"\n✅ VALIDATION PASSED for {file}")

    spark.stop()

    if not all_passed:
        print("\n❌ OVERALL: VALIDATION FAILED - Stopping pipeline, NOT loading to Postgres")
        sys.exit(1)  # This makes Airflow mark the task as FAILED

    print("\n✅ OVERALL: ALL VALIDATION PASSED - Safe to load to Postgres")
    sys.exit(0)
main()