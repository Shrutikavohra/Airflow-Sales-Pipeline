CREATE TABLE IF NOT EXISTS DailySalesSummary AS
SELECT
    DATE(order_date) AS order_date,
    SUM(total_sales) AS total_sales,
    COUNT(DISTINCT customer_id) AS unique_customers
FROM FactSales
GROUP BY DATE(order_date);