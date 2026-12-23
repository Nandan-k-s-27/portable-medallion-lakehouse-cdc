-- Net revenue by month and city, using the city each customer lived in when they ordered.
CREATE OR REPLACE VIEW gold.q1_revenue_by_month_city AS
SELECT s.order_month, c.city, COUNT(DISTINCT s.order_id) AS orders, SUM(s.net_inr) AS net_revenue_inr
FROM gold.sales AS s
INNER JOIN gold.dim_customer AS c ON s.customer_sk = c.customer_sk
GROUP BY s.order_month, c.city;
