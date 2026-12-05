-- Gold Mart: Daily Sales by Category
CREATE OR REPLACE TABLE gold.daily_sales_by_category AS
SELECT
    f.sale_date,
    p.category,
    COUNT(DISTINCT f.transaction_id) AS transaction_count,
    SUM(f.quantity) AS total_units,
    ROUND(SUM(f.gross_amount), 2) AS total_revenue_php,
    ROUND(AVG(f.gross_amount), 2) AS avg_basket_php
FROM gold.fact_sales f
INNER JOIN gold.dim_product p ON f.product_key = p.product_key
GROUP BY f.sale_date, p.category
ORDER BY f.sale_date ASC, total_revenue_php DESC;
