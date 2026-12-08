-- NgnWatch - Database Schema

CREATE TABLE IF NOT EXISTS naira_rates (
    id SERIAL PRIMARY KEY,
    base_currency VARCHAR(3) NOT NULL,
    rate_date DATE NOT NULL,
    ngn_rate NUMERIC(18, 6),
    eur_rate NUMERIC(18, 6),
    gbp_rate NUMERIC(18, 6),
    pair VARCHAR(10),
    naira_per_dollar NUMERIC(18, 6),
    dollar_per_naira NUMERIC(18, 6),
    fetched_at TIMESTAMP,
    transformed_at TIMESTAMP,
    source VARCHAR(50),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (base_currency, rate_date)
);

CREATE INDEX IF NOT EXISTS idx_naira_rates_rate_date
    ON naira_rates (rate_date DESC);

CREATE INDEX IF NOT EXISTS idx_naira_rates_base_currency
    ON naira_rates (base_currency);

CREATE TABLE IF NOT EXISTS naira_rates_temp (
    base_currency VARCHAR(3),
    currency VARCHAR(3),
    rate NUMERIC(18, 6),
    rate_date DATE,
    fetched_at TIMESTAMP,
    transformed_at TIMESTAMP,
    source VARCHAR(50),
    pair VARCHAR(10)
);