-- 2010-01-01 to 2034-12-31; the orders contract rejects older dates.
-- The Indian financial year runs from April to March.
INSERT INTO gold.dim_date
WITH digits AS (
  SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
  UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9
),
days AS (
  SELECT CAST(DATE '2010-01-01' + (a.n + 10 * b.n + 100 * c.n + 1000 * d.n) AS DATE) AS date_day
  FROM digits AS a CROSS JOIN digits AS b CROSS JOIN digits AS c CROSS JOIN digits AS d
),
parts AS (
  SELECT
    date_day,
    CAST(EXTRACT(YEAR FROM date_day) AS INTEGER) AS y,
    CAST(EXTRACT(MONTH FROM date_day) AS INTEGER) AS m,
    CAST(EXTRACT(DOW FROM date_day) AS INTEGER) AS dow
  FROM days
  WHERE date_day <= DATE '2034-12-31'
)
SELECT
  date_day, y, m, CAST(DATE_TRUNC('month', date_day) AS DATE), dow, dow IN (0, 6),
  CASE
    WHEN m >= 4 THEN 'FY' || CAST(y AS VARCHAR) || '-' || RIGHT(CAST(y + 1 AS VARCHAR), 2)
    ELSE 'FY' || CAST(y - 1 AS VARCHAR) || '-' || RIGHT(CAST(y AS VARCHAR), 2)
  END,
  CASE WHEN m >= 10 THEN 3 WHEN m >= 7 THEN 2 WHEN m >= 4 THEN 1 ELSE 4 END
FROM parts
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_date);
