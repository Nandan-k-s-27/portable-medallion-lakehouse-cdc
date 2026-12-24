-- One row per order line. An order is rebuilt when anything it is made of changed: the order, a
-- line, a return, its customer's history, or a product that was missing before. Returns are found by
-- comparing with Silver, because one can move to another line and the line it left must change too.
DELETE FROM work.touched_orders;

INSERT INTO work.touched_orders
WITH returned AS (
  SELECT order_item_id, SUM(quantity) AS quantity
  FROM silver.returns
  WHERE NOT is_deleted
  GROUP BY order_item_id
)
SELECT order_id FROM work.staged_orders WHERE failed_rules = ''
UNION
SELECT order_id FROM work.staged_order_items WHERE failed_rules = ''
UNION
SELECT f.order_id
FROM gold.fact_sales AS f
INNER JOIN work.staged_order_items AS s ON f.order_item_id = s.order_item_id
WHERE s.failed_rules = ''
UNION
SELECT f.order_id
FROM gold.fact_sales AS f
LEFT JOIN returned AS r ON f.order_item_id = r.order_item_id
WHERE f.returned_quantity <> LEAST(COALESCE(r.quantity, 0), f.quantity)
UNION
SELECT o.order_id
FROM silver.orders AS o
INNER JOIN work.touched_customers AS c ON o.customer_id = c.customer_id
UNION
SELECT i.order_id
FROM silver.order_items AS i
INNER JOIN work.staged_products AS p ON i.product_id = p.product_id
INNER JOIN gold.fact_sales AS f ON i.order_item_id = f.order_item_id
WHERE p.failed_rules = '' AND f.product_id = -1;

DELETE FROM gold.fact_sales
WHERE order_id IN (SELECT order_id FROM work.touched_orders);

INSERT INTO gold.fact_sales
WITH returned AS (
  SELECT order_item_id, SUM(quantity) AS quantity
  FROM silver.returns
  WHERE NOT is_deleted
  GROUP BY order_item_id
),
lines AS (
  SELECT
    i.order_item_id, i.order_id, o.customer_id, i.product_id, o.order_ts, o.status, o.currency,
    i.quantity, i.unit_price, i.unit_cost,
    CAST(LEAST(COALESCE(r.quantity, 0), i.quantity) AS INTEGER) AS returned_quantity
  FROM silver.orders AS o
  INNER JOIN silver.order_items AS i ON o.order_id = i.order_id
  LEFT JOIN returned AS r ON i.order_item_id = r.order_item_id
  WHERE NOT o.is_deleted AND NOT i.is_deleted
    AND o.order_id IN (SELECT order_id FROM work.touched_orders)
)
SELECT
  l.order_item_id, l.order_id,
  COALESCE(c.customer_sk, 'unknown'), l.customer_id, COALESCE(p.product_id, -1),
  l.order_ts, CAST(l.order_ts AS DATE), l.status, l.currency,
  l.quantity, l.returned_quantity, l.unit_price, l.unit_cost,
  -- the widest type inside the multiplication: DECIMAL(18) overflows there, and one absurd line would
  -- stop its batch and every later one
  CAST(l.quantity AS DECIMAL(38, 0)) * l.unit_price,
  CAST(l.quantity - l.returned_quantity AS DECIMAL(38, 0)) * l.unit_price,
  CAST(l.quantity - l.returned_quantity AS DECIMAL(38, 0)) * (l.unit_price - l.unit_cost)
FROM lines AS l
LEFT JOIN gold.dim_customer AS c
  ON l.customer_id = c.customer_id AND l.order_ts >= c.valid_from AND l.order_ts < c.valid_to
LEFT JOIN gold.dim_product AS p ON l.product_id = p.product_id;
