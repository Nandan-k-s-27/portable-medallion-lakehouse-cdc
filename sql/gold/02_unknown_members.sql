-- Sales whose customer or product is still in quarantine point here until the row is fixed.
INSERT INTO gold.dim_customer
SELECT
  'unknown', -1, 'Unknown', 'Unknown', 'Unknown',
  TIMESTAMP '1900-01-01 00:00:00', TIMESTAMP '9999-12-31 00:00:00', TRUE, FALSE
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_customer WHERE customer_id = -1);

INSERT INTO gold.dim_product
SELECT -1, 'unknown', 'Unknown', 'Unknown', 0, FALSE, FALSE
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_product WHERE product_id = -1);
