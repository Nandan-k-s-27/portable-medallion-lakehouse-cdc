-- Run once as an administrator, before `medallion run --platform snowflake`.
-- Then attach the pipeline user's public key:
--   ALTER USER medallion_pipeline SET RSA_PUBLIC_KEY = '...';
USE ROLE accountadmin;

CREATE RESOURCE MONITOR IF NOT EXISTS medallion_monitor WITH CREDIT_QUOTA = 20 FREQUENCY = MONTHLY
START_TIMESTAMP = IMMEDIATELY TRIGGERS ON 80 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND;

CREATE WAREHOUSE IF NOT EXISTS medallion_wh WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE
INITIALLY_SUSPENDED = TRUE STATEMENT_TIMEOUT_IN_SECONDS = 1800 RESOURCE_MONITOR = medallion_monitor;

CREATE DATABASE IF NOT EXISTS medallion;

-- One role writes all layers, because one transaction spans them. Readers see Gold only.
CREATE ROLE IF NOT EXISTS medallion_loader;
CREATE ROLE IF NOT EXISTS medallion_reader;
CREATE ROLE IF NOT EXISTS medallion_support;
GRANT ROLE medallion_loader TO ROLE sysadmin;
GRANT ROLE medallion_reader TO ROLE sysadmin;
GRANT ROLE medallion_support TO ROLE sysadmin;

GRANT USAGE ON WAREHOUSE medallion_wh TO ROLE medallion_loader;
GRANT USAGE ON WAREHOUSE medallion_wh TO ROLE medallion_reader;
GRANT USAGE ON WAREHOUSE medallion_wh TO ROLE medallion_support;
GRANT USAGE, CREATE SCHEMA ON DATABASE medallion TO ROLE medallion_loader;
GRANT USAGE ON DATABASE medallion TO ROLE medallion_reader;
GRANT USAGE ON DATABASE medallion TO ROLE medallion_support;

USE ROLE medallion_loader;
USE DATABASE medallion;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE STAGE IF NOT EXISTS ops.landing;

USE ROLE accountadmin;
GRANT USAGE ON SCHEMA medallion.gold TO ROLE medallion_reader;
GRANT SELECT ON FUTURE TABLES IN SCHEMA medallion.gold TO ROLE medallion_reader;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA medallion.gold TO ROLE medallion_reader;
GRANT USAGE ON SCHEMA medallion.silver TO ROLE medallion_support;
GRANT SELECT ON FUTURE TABLES IN SCHEMA medallion.silver TO ROLE medallion_support;

CREATE USER IF NOT EXISTS medallion_pipeline TYPE = service
DEFAULT_ROLE = medallion_loader DEFAULT_WAREHOUSE = medallion_wh;
GRANT ROLE medallion_loader TO USER medallion_pipeline;
