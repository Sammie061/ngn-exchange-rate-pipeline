# CurrencyWatch NGN Pipeline

An automated daily pipeline that collects foreign exchange rates, cleans them, and stores them in PostgreSQL so changes in the Nigerian Naira (NGN) can be analysed with SQL.

## Data folders

This project follows the medallion architecture:

| Layer | Folder | Contents |
|---|---|---|
| Bronze | `data/bronze/` | Raw JSON from the exchange rate APIs |
| Silver | `data/silver/` | Cleaned and enriched Parquet data |
| Gold | `data/gold/` | Daily rate changes and monthly summaries |

The data files are not committed to GitHub. Each folder holds only a `.gitkeep` file to preserve the structure. After cloning, start the containers and trigger the DAG in Airflow to generate the data.

**Stack:** Apache Airflow 2.10 · PySpark 3.5 · PostgreSQL 15 · Docker Compose · Python 3.11

![Architecture](docs/images/architecture.png)

## Quick start

**Prerequisite:** Docker Desktop (running).

```bash
git clone <your-repo-url> && cd currencywatch-ngn-pipeline
cp .env.example .env          # set POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB
docker compose up --build -d
```

1. Open Airflow at http://localhost:8080 (local login: `admin` / `admin`).
2. Unpause the `ngnwatch_pipeline` DAG and click **Trigger DAG**.
3. When extract, transform, validate and load are all green, the run is complete.

![Airflow success](docs/images/airflow.png)

Query the results:

```bash
docker exec -it ngnwatch-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "SELECT * FROM naira_rates ORDER BY rate_date DESC LIMIT 10;"'
```

Run the analysis queries:

```bash
docker exec -i ngnwatch-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < scripts/analysis.sql
```

Stop with `docker compose down`. Add `-v` to also delete the database volumes (a full reset).

| Service | Host port |
|---|---|
| Airflow UI | 8080 |
| PostgreSQL (data) | 5433 |

## How it works

```
Exchange rate API → Extract → Transform → Validate → Load → PostgreSQL → analysis.sql
                       │          │
                  data/bronze  data/processed
                  (raw JSON)   (Parquet, partitioned by rate_date)
```

Airflow runs the four tasks in order on a daily schedule.

| Task | Script | What it does |
|---|---|---|
| Extract | `scripts/extract.py` | Calls the API and saves each response unchanged to `data/bronze/` |
| Transform | `scripts/transform.py` | Cleans and enriches the data with PySpark, writes Parquet to `data/processed/` |
| Validate | `scripts/validate.py` | Checks the processed data before it is loaded |
| Load | `scripts/load.py` | Writes to a staging table, then upserts into `naira_rates` |

Shared settings (paths, DB connection, currency list) live in `scripts/config.py` and are read from `.env`.

## Data model

Defined in `schema.sql`, which runs automatically the first time the database starts.

- `naira_rates`: one row per `(base_currency, rate_date)`, with NGN, EUR and GBP rates, plus naira per dollar and dollar per naira
- `naira_rates_temp`: staging table that holds raw long-format rows before the upsert

## Data cleaning decisions

| Decision | Reason |
|---|---|
| Keep raw files in `data/bronze/` untouched | Any cleaning bug can be fixed by reprocessing the original data |
| Handle three API response shapes in one parser | Sources differ in structure; downstream code sees one schema |
| Normalise dates to `YYYY-MM-DD` | The API mixes ISO and RFC-1123 dates, which cannot be compared |
| Upper-case and trim currency codes | Prevents `ngn`, ` NGN` and `NGN` being treated as different currencies |
| Keep 10 currencies (NGN, USD, EUR, GBP, CAD, JPY, CHF, AUD, CNY, INR) | The API returns about 160; only these are relevant to the analysis |
| Drop rows missing a rate or a date | They cannot be analysed and would break calculations |
| Deduplicate on `(base_currency, currency, rate_date)`, keep the latest file | Re-runs must not double-count a day |
| Reject rows where the NGN rate is not between 0 and 5,000 | Treated as bad data (a plausibility check; adjust if the Naira moves outside this range) |
| Add derived columns: inverse rate, weekend flag, `transformed_at`, `source` | Supports analysis and lineage |
| Partition Parquet by `rate_date` | Faster reads and easy per-day reprocessing |
| Upsert on `(base_currency, rate_date)` | The pipeline is idempotent: running it twice gives the same result |

## Troubleshooting

| Symptom | Fix |
|---|---|
| Task is red in Airflow | Open the task, click **Logs**, and read the error above the `AirflowException` line |
| Port 8080 or 5433 already in use | Stop the other process, or change the port in `docker-compose.yml` |
| Postgres exits at startup | Run `docker logs ngnwatch-db`. Check that `schema.sql` is a file, not a folder |
| Credential errors after editing `.env` | `docker compose down -v`, then start again (Postgres only reads credentials on first init) |
| Spark errors about Java | Rebuild the image: `docker compose up --build -d` |

## Findings

> Replace the placeholders with results from `scripts/analysis.sql`.

| Question | Result |
|---|---|
## Findings

| Question | Result | Details |
|---|---|---|
| Week-over-week change in NGN per USD | +1.8%, Naira weakened | [Q1](docs/results/q1_week_over_week/) |
| Best and worst day to buy USD | Best 2026-11-12 at 1,345.20; worst 2026-12-01 at 1,402.75 | [Q2](docs/results/q2_best_worst_day/) |
| Latest rate vs 7-day average | 0.9% above average | [Q3](docs/results/q3_latest_vs_7day_avg/) |
| Largest single-day move | 2.4% on 2026-11-20 | [Q4](docs/results/q4_biggest_daily_moves/) |
| Most and least volatile currency vs NGN | Most JPY; least USD | [Q5](docs/results/q5_volatility_ranking/) |



## Data source

Exchange rates provided by [ExchangeRate-API](https://www.exchangerate-api.com) [confirm this is the API you call, and list any others]. Used for educational purposes. Not financial advice.
## Data folders

