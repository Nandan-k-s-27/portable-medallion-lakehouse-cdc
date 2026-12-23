-- Repeat purchase rate at 30, 60 and 90 days, by first-order month. A rate stays empty until
-- every customer in the month has had the full window, so young months do not look worse.
CREATE OR REPLACE VIEW gold.q2_repeat_purchase_rate AS
WITH orders AS (
  SELECT DISTINCT customer_id, order_id, order_ts, order_date FROM gold.sales
),
ranked AS (
  SELECT
    customer_id, order_date AS first_date,
    LEAD(order_date) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS second_date,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS order_no
  FROM orders
),
cohorts AS (
  SELECT
    CAST(DATE_TRUNC('month', first_date) AS DATE) AS first_order_month,
    COUNT(*) AS customers,
    MAX(first_date) AS newest,
    SUM(CASE WHEN second_date - first_date <= 30 THEN 1 ELSE 0 END) AS d30,
    SUM(CASE WHEN second_date - first_date <= 60 THEN 1 ELSE 0 END) AS d60,
    SUM(CASE WHEN second_date - first_date <= 90 THEN 1 ELSE 0 END) AS d90
  FROM ranked
  WHERE order_no = 1
  GROUP BY 1
),
latest AS (
  SELECT MAX(order_date) AS as_of FROM orders
)
SELECT
  c.first_order_month, c.customers,
  CASE WHEN c.newest + 30 <= l.as_of THEN CAST(ROUND(100.0 * c.d30 / c.customers, 2) AS DECIMAL(5, 2)) END
    AS repeat_pct_30d,
  CASE WHEN c.newest + 60 <= l.as_of THEN CAST(ROUND(100.0 * c.d60 / c.customers, 2) AS DECIMAL(5, 2)) END
    AS repeat_pct_60d,
  CASE WHEN c.newest + 90 <= l.as_of THEN CAST(ROUND(100.0 * c.d90 / c.customers, 2) AS DECIMAL(5, 2)) END
    AS repeat_pct_90d
FROM cohorts AS c CROSS JOIN latest AS l;
