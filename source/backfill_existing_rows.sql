-- For a shop that already had rows when the change log was installed: triggers only see what happens
-- after them. Run once, as an administrator, right after source/sql/02_change_log.sql:
--   psql -v ON_ERROR_STOP=1 -f source/backfill_existing_rows.sql
-- Writes to the shop wait until it is done. Running it again adds nothing.
BEGIN;
LOCK TABLE shop.customers, shop.products, shop.orders, shop.order_items IN SHARE ROW EXCLUSIVE MODE;

INSERT INTO cdc.change_log (table_name, op, row_data, changed_at)
SELECT 'customers', 'I', to_jsonb(t), clock_timestamp() FROM shop.customers AS t
WHERE NOT EXISTS (SELECT 1 FROM cdc.change_log AS c WHERE c.table_name = 'customers'
                  AND c.row_data -> 'customer_id' = to_jsonb(t.customer_id));

INSERT INTO cdc.change_log (table_name, op, row_data, changed_at)
SELECT 'products', 'I', to_jsonb(t), clock_timestamp() FROM shop.products AS t
WHERE NOT EXISTS (SELECT 1 FROM cdc.change_log AS c WHERE c.table_name = 'products'
                  AND c.row_data -> 'product_id' = to_jsonb(t.product_id));

INSERT INTO cdc.change_log (table_name, op, row_data, changed_at)
SELECT 'orders', 'I', to_jsonb(t), clock_timestamp() FROM shop.orders AS t
WHERE NOT EXISTS (SELECT 1 FROM cdc.change_log AS c WHERE c.table_name = 'orders'
                  AND c.row_data -> 'order_id' = to_jsonb(t.order_id));

INSERT INTO cdc.change_log (table_name, op, row_data, changed_at)
SELECT 'order_items', 'I', to_jsonb(t), clock_timestamp() FROM shop.order_items AS t
WHERE NOT EXISTS (SELECT 1 FROM cdc.change_log AS c WHERE c.table_name = 'order_items'
                  AND c.row_data -> 'order_item_id' = to_jsonb(t.order_item_id));
COMMIT;
