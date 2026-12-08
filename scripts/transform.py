# scripts/transform_spark.py
# CurrencyWatch - Transform (PySpark version)
# Reads raw (bronze) JSON -> Transform -> writes processed parquet partitioned by rate_date
#
# Requires: pip install pyspark   (and a Java 8/11/17 runtime installed)

import os
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType, DoubleType

BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
PROCESSED_DIR = BASE_DIR / "data" / "processed"
PROCESSED_PARQUET = PROCESSED_DIR / "fx_rates.parquet"

TARGET_CURRENCIES = ["NGN", "USD", "EUR", "GBP", "CAD", "JPY", "CHF", "AUD", "CNY", "INR"]


def get_spark():
    return (
        SparkSession.builder
        .appName("CurrencyWatch-Transform")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")   # small data -> fewer shuffle partitions
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "2g")  
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") 
        .getOrCreate()
    )


def read_bronze(spark):
    """
    Read every raw JSON file as one whole-text row (one row per file), so we can
    handle the different API shapes in a single pass:

      1. {"base": "USD", "date": "2026-12-06", "rates": {...}}
      2. {"base_code": "USD", "time_last_update_utc": "...", "conversion_rates": {...}}
      3. history format: {"date": "...", "usd": {...rates...}}
    """
    return (
        spark.read.option("wholetext", True).text(f"{BRONZE_DIR.as_posix()}/*.json")
        .withColumn("source_file", F.input_file_name())
    )


def transform(raw_df):
    # ---- 1. Parse top-level JSON into a map<string,string> (values stay as raw JSON text)
    top = F.from_json(F.col("value"), MapType(StringType(), StringType()))
    df = raw_df.withColumn("top", top)

    # first top-level entry whose value is a JSON object (i.e. the rates dict)
    obj_entries = F.filter(F.map_entries("top"), lambda e: e["value"].startswith("{"))
    first_obj = F.element_at(obj_entries, 1)

    base = F.coalesce(
        F.col("top")["base"],
        F.col("top")["base_code"],
        F.when(first_obj["key"].isin("rates", "conversion_rates"), F.lit("USD"))
         .otherwise(F.upper(first_obj["key"])),       # history format: key IS the base
        F.lit("USD"),
    )

    raw_date = F.coalesce(F.col("top")["date"], F.col("top")["time_last_update_utc"])
    # ISO date ("2026-12-06...") or RFC-1123 ("Sun, 06 Dec 2026 00:00:01 +0000")
    rate_date = (
        F.when(raw_date.rlike(r"^\d{4}-\d{2}-\d{2}"), F.to_date(F.substring(raw_date, 1, 10)))
         .otherwise(F.to_date(F.to_timestamp(raw_date, "EEE, dd MMM yyyy HH:mm:ss Z")))
    )

    rates_map = F.from_json(first_obj["value"], MapType(StringType(), DoubleType()))

    parsed = df.select(
        base.alias("base_currency"),
        rate_date.alias("rate_date"),
        "source_file",
        F.explode(rates_map).alias("currency", "rate"),   # one row per currency
    )

    # ---- 2. Clean
    cleaned = (
        parsed
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("base_currency", F.upper(F.trim(F.col("base_currency"))))
        .dropna(subset=["rate", "rate_date"])
        .filter(F.col("currency").isin(TARGET_CURRENCIES))
    )

    # Deduplicate, keeping the "last" record (latest file name) per key
    key = ["base_currency", "currency", "rate_date"]
    w_dedupe = Window.partitionBy(*key).orderBy(F.col("source_file").desc())
    cleaned = (
        cleaned
        .withColumn("_rn", F.row_number().over(w_dedupe))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "source_file")
    )

    # ---- 3. Enrich
    # NGN rate for each (base_currency, rate_date) snapshot
    w_snapshot = Window.partitionBy("base_currency", "rate_date")
    enriched = (
        cleaned
        .withColumn(
            "ngn_rate",
            F.max(F.when(F.col("currency") == "NGN", F.col("rate"))).over(w_snapshot),
        )
        .withColumn(
            "usd_to_ngn",
            F.when(F.col("base_currency") == "USD", F.col("ngn_rate")),
        )
        .withColumn(
            "inverse_rate",
            F.when(F.col("rate") != 0, F.lit(1.0) / F.col("rate")),
        )
        .withColumn("rate_change_pct", F.lit(None).cast("double"))   # filled in load step
        # dayofweek: 1 = Sunday ... 7 = Saturday
        .withColumn("is_weekend", F.dayofweek("rate_date").isin(1, 7))
        .withColumn("transformed_at", F.current_timestamp())
        .withColumn("source", F.lit("exchangerate_api"))
    )

    # Reorder to match original output
    result = enriched.select(
        "base_currency", "currency", "rate", "rate_date",
        "ngn_rate", "usd_to_ngn", "inverse_rate", "rate_change_pct",
        "is_weekend", "transformed_at", "source",
    )

    # ---- 4. Validation - filter bad data (also drops rows with no NGN rate)
    result = result.filter((F.col("ngn_rate") > 0) & (F.col("ngn_rate") < 5000))

    return result


def main():
    if not list(BRONZE_DIR.glob("*.json")):
        print("No bronze files found. Run extract.py first.")
        return

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw_df = read_bronze(spark)
        final_df = transform(raw_df).cache()

        total = final_df.count()
        if total == 0:
            print("No valid data after transform.")
            return

        print(f"Total rows: {total}")
        final_df.show(10, truncate=False)

        # ---- 5. Save as Parquet, partitioned by rate_date
        os.makedirs(PROCESSED_DIR, exist_ok=True)
        (
            final_df
            .withColumn("rate_date", F.col("rate_date").cast("string"))
            .coalesce(1)   
            .write
            .mode("overwrite")
            .partitionBy("rate_date")
            .parquet(PROCESSED_PARQUET.as_posix())
        )
        print(f"Saved to {PROCESSED_PARQUET}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()