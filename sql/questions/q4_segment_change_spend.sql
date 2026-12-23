-- Spend in the 90 days before and after a customer changes segment. Only changes with 90 days of
-- data on both sides count; otherwise "after" would be cut short.
CREATE OR REPLACE VIEW gold.q4_segment_change_spend AS
WITH versions AS (
  SELECT
    customer_id, segment, valid_from, is_deleted,
    LAG(segment) OVER (PARTITION BY customer_id ORDER BY valid_from, valid_to) AS old_segment
  FROM gold.dim_customer
),
bounds AS (
  SELECT MIN(order_ts) AS first_ts, MAX(order_ts) AS last_ts FROM gold.sales
),
moves AS (
  SELECT v.customer_id, v.old_segment, v.segment AS new_segment, v.valid_from AS moved_at
  FROM versions AS v CROSS JOIN bounds AS b
  WHERE v.old_segment <> v.segment AND NOT v.is_deleted
    AND v.valid_from - INTERVAL '90 days' >= b.first_ts
    AND v.valid_from + INTERVAL '90 days' <= b.last_ts
),
spend AS (
  SELECT
    m.customer_id, m.moved_at, m.old_segment, m.new_segment,
    COALESCE(SUM(CASE WHEN s.order_ts < m.moved_at THEN s.net_inr END), 0) AS before_inr,
    COALESCE(SUM(CASE WHEN s.order_ts >= m.moved_at THEN s.net_inr END), 0) AS after_inr
  FROM moves AS m
  LEFT JOIN gold.sales AS s
    ON m.customer_id = s.customer_id
    AND s.order_ts >= m.moved_at - INTERVAL '90 days'
    AND s.order_ts < m.moved_at + INTERVAL '90 days'
  GROUP BY m.customer_id, m.moved_at, m.old_segment, m.new_segment
)
SELECT
  old_segment, new_segment, COUNT(*) AS changes,
  SUM(before_inr) AS spend_90d_before_inr, SUM(after_inr) AS spend_90d_after_inr
FROM spend
GROUP BY old_segment, new_segment;
