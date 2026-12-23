-- Optional, Enterprise edition. Run after the first load, when the Silver tables exist.
-- The pipeline and support roles see contact details; every other role sees a mask.
USE ROLE accountadmin;
USE DATABASE medallion;

CREATE MASKING POLICY IF NOT EXISTS ops.mask_contact AS (val VARCHAR) -- noqa: LT01, CP02
RETURNS VARCHAR ->
CASE WHEN CURRENT_ROLE() IN ('MEDALLION_LOADER', 'MEDALLION_SUPPORT') THEN val ELSE '***' END;

ALTER TABLE silver.customer_changes MODIFY COLUMN email SET MASKING POLICY ops.mask_contact;
ALTER TABLE silver.customer_changes MODIFY COLUMN phone SET MASKING POLICY ops.mask_contact;
