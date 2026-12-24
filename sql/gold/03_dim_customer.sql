-- SCD2: rebuild the history of the customers this batch touched and leave the rest alone.
-- Safe to rerun, handles several changes per batch and batches that arrive out of order.
DELETE FROM work.touched_customers;

INSERT INTO work.touched_customers
SELECT DISTINCT customer_id FROM work.staged_customers WHERE failed_rules = '';

DELETE FROM gold.dim_customer
WHERE customer_id IN (SELECT customer_id FROM work.touched_customers);

INSERT INTO gold.dim_customer
WITH changes AS (
  SELECT
    c.customer_id, c.full_name, c.city, c.segment, c.is_deleted, c.sequence_no,
    -- change order decides; the running maximum keeps time moving forward if a source clock steps back
    MAX(c.changed_at) OVER (
      PARTITION BY c.customer_id ORDER BY c.sequence_no
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS changed_at,
    MD5(CONCAT_WS(CHR(31), c.full_name, c.city, c.segment, CASE WHEN c.is_deleted THEN 'D' ELSE '' END)) AS hash_diff
  FROM (
    SELECT
      customer_id, COALESCE(full_name, '~') AS full_name, COALESCE(city, '~') AS city,
      COALESCE(segment, '~') AS segment, is_deleted, sequence_no, changed_at
    FROM silver.customer_changes
    WHERE customer_id IN (SELECT customer_id FROM work.touched_customers)
  ) AS c
),
flagged AS (
  SELECT changes.*, LAG(hash_diff) OVER (PARTITION BY customer_id ORDER BY sequence_no) AS prev_hash
  FROM changes
),
versions AS (
  SELECT
    flagged.*,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY sequence_no) AS version_no,
    LEAD(changed_at) OVER (PARTITION BY customer_id ORDER BY sequence_no) AS next_changed_at
  FROM flagged
  WHERE prev_hash IS NULL OR prev_hash <> hash_diff
)
SELECT
  -- the key names the change that opened the version, so a rebuild gives the same key
  MD5(CAST(customer_id AS VARCHAR) || '|' || CAST(sequence_no AS VARCHAR)),
  customer_id, full_name, city, segment,
  CASE WHEN version_no = 1 THEN TIMESTAMP '1900-01-01 00:00:00' ELSE changed_at END,
  COALESCE(next_changed_at, TIMESTAMP '9999-12-31 00:00:00'),
  next_changed_at IS NULL,
  is_deleted
FROM versions;
