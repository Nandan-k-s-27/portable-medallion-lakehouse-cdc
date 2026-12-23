-- Monthly net revenue in INR and USD at the exchange rate of the order date.
CREATE OR REPLACE VIEW gold.q5_monthly_revenue AS
SELECT order_month, SUM(net_inr) AS net_revenue_inr, SUM(net_usd) AS net_revenue_usd
FROM gold.sales
GROUP BY order_month;
