-- Type 1: the newest description wins.
DELETE FROM gold.dim_product
WHERE product_id IN (SELECT product_id FROM work.staged_products WHERE failed_rules = '');

INSERT INTO gold.dim_product
SELECT product_id, sku, name, category, list_price, is_active, is_deleted
FROM silver.products
WHERE product_id IN (SELECT product_id FROM work.staged_products WHERE failed_rules = '');
