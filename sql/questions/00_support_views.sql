-- Rates are published on working days, so each one stays valid until the next. The factors are
-- fixed to eight decimals: from here on the arithmetic is exact and equal on every platform.
CREATE OR REPLACE VIEW gold.fx_daily AS
WITH published AS (
  SELECT
    rate_date,
    MAX(CASE WHEN currency = 'INR' THEN rate END) AS inr,
    MAX(CASE WHEN currency = 'USD' THEN rate END) AS usd
  FROM silver.fx_rates
  WHERE NOT is_deleted
  GROUP BY rate_date
),
valid AS (
  SELECT
    rate_date, inr, usd,
    COALESCE(LEAD(rate_date) OVER (ORDER BY rate_date), DATE '9999-12-31') AS next_date
  FROM published
  WHERE inr IS NOT NULL AND usd IS NOT NULL
),
daily AS (
  SELECT d.date_day, v.inr, v.usd
  FROM gold.dim_date AS d
  INNER JOIN valid AS v ON d.date_day >= v.rate_date AND d.date_day < v.next_date
)
SELECT date_day, 'INR' AS currency, CAST(1 AS DECIMAL(18, 8)) AS to_inr, CAST(usd / inr AS DECIMAL(18, 8)) AS to_usd
FROM daily
UNION ALL
SELECT date_day, 'USD', CAST(inr / usd AS DECIMAL(18, 8)), CAST(1 AS DECIMAL(18, 8)) FROM daily
UNION ALL
SELECT date_day, 'EUR', CAST(inr AS DECIMAL(18, 8)), CAST(usd AS DECIMAL(18, 8)) FROM daily;

-- Completed sales in both reporting currencies. Cancelled orders are not revenue.
CREATE OR REPLACE VIEW gold.sales AS
SELECT
  f.order_item_id, f.order_id, f.customer_sk, f.customer_id, f.product_id, f.order_ts, f.order_date,
  CAST(DATE_TRUNC('month', f.order_date) AS DATE) AS order_month, f.quantity, f.returned_quantity,
  CAST(ROUND(f.net_amount * x.to_inr, 2) AS DECIMAL(38, 2)) AS net_inr,
  CAST(ROUND(f.net_amount * x.to_usd, 2) AS DECIMAL(38, 2)) AS net_usd,
  CAST(ROUND(f.margin_amount * x.to_inr, 2) AS DECIMAL(38, 2)) AS margin_inr
FROM gold.fact_sales AS f
INNER JOIN gold.fx_daily AS x ON f.order_date = x.date_day AND f.currency = x.currency
WHERE f.order_status <> 'cancelled';
