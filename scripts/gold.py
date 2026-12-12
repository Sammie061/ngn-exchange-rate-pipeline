"""
CurrencyWatch - Gold step
Reads silver Parquet -> writes business-ready summaries to data/gold.
"""
from pathlib import Path

import pandas as pd

BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_PARQUET = BASE_DIR / "data" / "silver" / "fx_rates.parquet"
GOLD_DIR = BASE_DIR / "data" / "gold"


def main():
    df = pd.read_parquet(SILVER_PARQUET)
    df["base_currency"] = df["base_currency"].astype(str)
    df["rate_date"] = pd.to_datetime(df["rate_date"].astype(str))

    # Silver has one row per target currency, so keep one NGN rate per base and date
    daily = (
        df[["base_currency", "rate_date", "ngn_rate"]]
        .drop_duplicates(["base_currency", "rate_date"])
        .sort_values(["base_currency", "rate_date"])
    )
    daily["pct_change"] = daily.groupby("base_currency")["ngn_rate"].pct_change() * 100

    month = daily["rate_date"].dt.strftime("%Y-%m").rename("month")
    monthly = (
        daily.groupby(["base_currency", month])["ngn_rate"]
        .agg(avg_rate="mean", min_rate="min", max_rate="max", records="count")
        .reset_index()
    )

    GOLD_DIR.mkdir(parents=True, exist_ok=True)
    daily.to_parquet(GOLD_DIR / "daily_rate_changes.parquet", index=False)
    monthly.to_parquet(GOLD_DIR / "monthly_summary.parquet", index=False)
    print(f"Gold saved: {len(daily)} daily rows, {len(monthly)} monthly rows")


if __name__ == "__main__":
    main()
