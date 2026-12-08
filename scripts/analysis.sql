-- ============================================================
-- NgnWatch - Analysis
-- Business Problem: When is the naira cheap / expensive?
-- Table: fx_rates(rate_date DATE, currency TEXT, rate_ngn NUMERIC)
-- rate_ngn = NGN to buy 1 unit of currency. LOWER = cheaper to buy.
-- Period: Last 60 days
-- ============================================================


-- ============================================================
-- Q1: Week-over-week change - is Naira getting stronger or weaker?
-- ============================================================

WITH this_week AS (
    SELECT base_currency AS currency, AVG(ngn_rate) AS avg_rate
    FROM naira_rates
    WHERE rate_date > CURRENT_DATE - INTERVAL '7 days'
    GROUP BY base_currency
),
last_week AS (
    SELECT base_currency AS currency, AVG(ngn_rate) AS avg_rate
    FROM naira_rates
    WHERE rate_date > CURRENT_DATE - INTERVAL '14 days'
      AND rate_date <= CURRENT_DATE - INTERVAL '7 days'
    GROUP BY base_currency
)
SELECT
    t.currency,
    ROUND((t.avg_rate)::numeric, 2) AS this_week_avg,
    ROUND((l.avg_rate)::numeric, 2) AS last_week_avg,
    ROUND(((t.avg_rate - l.avg_rate) / l.avg_rate * 100)::numeric, 2) AS wow_pct_change,
    CASE WHEN t.avg_rate < l.avg_rate THEN 'NAIRA STRONGER'
         WHEN t.avg_rate > l.avg_rate THEN 'NAIRA WEAKER'
         ELSE 'FLAT' END AS verdict
FROM this_week t
JOIN last_week l ON t.currency = l.currency
ORDER BY wow_pct_change DESC;


-- ============================================================
-- Q2: Best and worst day to buy each currency (last 60 days)
-- Best = lowest ngn_rate (fewer Naira needed). Worst = highest ngn_rate.
-- ============================================================

WITH ranked AS (
    SELECT
        base_currency AS currency,
        rate_date,
        ngn_rate,
        ROW_NUMBER() OVER (PARTITION BY base_currency ORDER BY ngn_rate ASC) AS best_rank,
        ROW_NUMBER() OVER (PARTITION BY base_currency ORDER BY ngn_rate DESC) AS worst_rank
    FROM naira_rates
    WHERE rate_date >= CURRENT_DATE - INTERVAL '60 days'
)
SELECT currency, 'BEST DAY TO BUY' AS label, rate_date, ngn_rate
FROM ranked WHERE best_rank = 1
UNION ALL
SELECT currency, 'WORST DAY TO BUY' AS label, rate_date, ngn_rate
FROM ranked WHERE worst_rank = 1
ORDER BY currency, label;

-- ============================================================
-- Q3: Latest rate vs 7-day moving average, per currency (each currency's own latest date)
-- ============================================================

WITH with_ma AS (
    SELECT
        base_currency AS currency,
        rate_date,
        ngn_rate,
        AVG(ngn_rate) OVER (
            PARTITION BY base_currency
            ORDER BY rate_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS ma_7d
    FROM naira_rates
),
latest AS (
    SELECT currency, MAX(rate_date) AS max_date
    FROM with_ma
    GROUP BY currency
)
SELECT
    w.currency,
    w.rate_date,
    w.ngn_rate,
    ROUND((w.ma_7d)::numeric, 2) AS ma_7d,
    ROUND(((w.ngn_rate - w.ma_7d) / w.ma_7d * 100)::numeric, 2) AS pct_vs_ma,
    CASE WHEN w.ngn_rate > w.ma_7d THEN 'ABOVE 7-DAY AVG'
         ELSE 'BELOW 7-DAY AVG' END AS verdict
FROM with_ma w
JOIN latest l ON w.currency = l.currency AND w.rate_date = l.max_date
ORDER BY w.currency;

-- ============================================================
-- Q4: Big daily moves, last 60 days (over 0.5% in one day)
-- ============================================================

WITH moves AS (
    SELECT
        base_currency AS currency,
        rate_date,
        LAG(ngn_rate) OVER (PARTITION BY base_currency ORDER BY rate_date) AS prev_rate,
        ngn_rate,
        (ngn_rate - LAG(ngn_rate) OVER (PARTITION BY base_currency ORDER BY rate_date))
        / LAG(ngn_rate) OVER (PARTITION BY base_currency ORDER BY rate_date) AS daily_change
    FROM naira_rates
    WHERE rate_date >= CURRENT_DATE - INTERVAL '60 days'
)
SELECT
    currency,
    rate_date,
    prev_rate,
    ngn_rate,
    ROUND((daily_change * 100)::numeric, 2) AS daily_pct_change
FROM moves
WHERE prev_rate IS NOT NULL AND ABS(daily_change) > 0.005
ORDER BY ABS(daily_change) DESC;

-- ============================================================
-- Q5: Most volatile currency (last 60 days)
-- ============================================================

WITH daily_returns AS (
    SELECT
        base_currency AS currency,
        rate_date,
        (ngn_rate - LAG(ngn_rate) OVER (PARTITION BY base_currency ORDER BY rate_date))
        / LAG(ngn_rate) OVER (PARTITION BY base_currency ORDER BY rate_date) AS daily_return
    FROM naira_rates
    WHERE rate_date >= CURRENT_DATE - INTERVAL '60 days'
)
SELECT
    currency,
    COUNT(*) AS days,
    ROUND((STDDEV(daily_return) * 100)::numeric, 3) AS volatility_pct,
    ROUND((STDDEV(daily_return) * SQRT(252) * 100)::numeric, 2) AS annualized_volatility_pct,
    RANK() OVER (ORDER BY STDDEV(daily_return) DESC) AS volatility_rank,
    CASE WHEN RANK() OVER (ORDER BY STDDEV(daily_return) DESC) = 1
         THEN 'MOST VOLATILE' ELSE '' END AS verdict
FROM daily_returns
WHERE daily_return IS NOT NULL
GROUP BY currency
ORDER BY volatility_pct DESC;