-- Removes everything setup.sql created, including all loaded data.
USE ROLE accountadmin;
DROP DATABASE IF EXISTS medallion;
DROP WAREHOUSE IF EXISTS medallion_wh;
DROP RESOURCE MONITOR IF EXISTS medallion_monitor;
DROP USER IF EXISTS medallion_pipeline;
DROP ROLE IF EXISTS medallion_support;
DROP ROLE IF EXISTS medallion_reader;
DROP ROLE IF EXISTS medallion_loader;
