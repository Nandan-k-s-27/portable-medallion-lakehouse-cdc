-- Top 10 products by margin, with their return rate.
CREATE OR REPLACE VIEW gold.q3_top_products AS
WITH ranked AS (
  SELECT
    s.product_id, SUM(s.margin_inr) AS margin_inr, SUM(s.quantity) AS units,
    SUM(s.returned_quantity) AS returned_units,
    ROW_NUMBER() OVER (ORDER BY SUM(s.margin_inr) DESC, s.product_id) AS position
  FROM gold.sales AS s
  WHERE s.product_id <> -1
  GROUP BY s.product_id
)
SELECT
  r.position, r.product_id, p.name, p.category, r.margin_inr, r.units,
  CAST(ROUND(100.0 * r.returned_units / r.units, 2) AS DECIMAL(5, 2)) AS return_pct
FROM ranked AS r
INNER JOIN gold.dim_product AS p ON r.product_id = p.product_id
WHERE r.position <= 10;
