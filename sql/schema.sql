-- Tables that do not depend on a contract. :json_type is JSON on DuckDB and VARIANT on Snowflake.
CREATE TABLE IF NOT EXISTS quarantine.rejected_rows (
  reject_id VARCHAR, source_table VARCHAR, key_value VARCHAR, payload :json_type, failed_rules VARCHAR,
  sequence_no BIGINT, op VARCHAR, _batch_id VARCHAR, _source_file VARCHAR, _source_row BIGINT,
  rejected_at TIMESTAMP, resolved_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ops.batches (
  batch_id VARCHAR, batch_no BIGINT, extracted_at TIMESTAMP, loaded_at TIMESTAMP,
  totals_consistent BOOLEAN, rows_landed BIGINT, rows_rejected BIGINT
);
CREATE TABLE IF NOT EXISTS ops.batch_sources (
  batch_id VARCHAR, source VARCHAR, status VARCHAR, rows_landed BIGINT, extracted_at TIMESTAMP, error VARCHAR
);
CREATE TABLE IF NOT EXISTS ops.batch_tables (
  batch_id VARCHAR, table_name VARCHAR, new_rows BIGINT, new_rejected BIGINT
);
CREATE TABLE IF NOT EXISTS ops.source_totals (
  batch_id VARCHAR, metric VARCHAR, grain VARCHAR, value DECIMAL(38, 2)
);
CREATE TABLE IF NOT EXISTS ops.run_log (
  run_id VARCHAR, pipeline VARCHAR, batch_id VARCHAR, started_at TIMESTAMP, ended_at TIMESTAMP,
  rows_read BIGINT, rows_written BIGINT, rows_rejected BIGINT, status VARCHAR, error VARCHAR
);

CREATE TABLE IF NOT EXISTS work.touched_customers (customer_id BIGINT);
CREATE TABLE IF NOT EXISTS work.touched_orders (order_id BIGINT);

CREATE TABLE IF NOT EXISTS gold.dim_customer (
  customer_sk VARCHAR, customer_id BIGINT, full_name VARCHAR, city VARCHAR, segment VARCHAR,
  valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN, is_deleted BOOLEAN
);
CREATE TABLE IF NOT EXISTS gold.dim_product (
  product_id BIGINT, sku VARCHAR, name VARCHAR, category VARCHAR, list_price DECIMAL(18, 2),
  is_active BOOLEAN, is_deleted BOOLEAN
);
CREATE TABLE IF NOT EXISTS gold.dim_date (
  date_day DATE, year_no INTEGER, month_no INTEGER, month_start DATE, day_of_week INTEGER,
  is_weekend BOOLEAN, financial_year VARCHAR, financial_quarter INTEGER
);
CREATE TABLE IF NOT EXISTS gold.fact_sales (
  order_item_id BIGINT, order_id BIGINT, customer_sk VARCHAR, customer_id BIGINT, product_id BIGINT,
  order_ts TIMESTAMP, order_date DATE, order_status VARCHAR, currency VARCHAR,
  quantity INTEGER, returned_quantity INTEGER, unit_price DECIMAL(18, 2), unit_cost DECIMAL(18, 2),
  gross_amount DECIMAL(38, 2), net_amount DECIMAL(38, 2), margin_amount DECIMAL(38, 2)
);
