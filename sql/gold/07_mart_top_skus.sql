-- Gold Mart: Top SKUs by Revenue
CREATE OR REPLACE TABLE gold.top_skus AS
SELECT
    p.sku,
    p.product_name,
    p.brand,
    p.category,
    COUNT(DISTINCT f.transaction_id) AS transaction_count,
    SUM(f.quantity) AS total_units,
    ROUND(SUM(f.gross_amount), 2) AS total_revenue_php,
    ROUND(AVG(f.unit_price), 2) AS avg_selling_price_php
FROM gold.fact_sales f
INNER JOIN gold.dim_product p ON f.product_key = p.product_key
GROUP BY p.sku, p.product_name, p.brand, p.category
ORDER BY total_revenue_php DESC;
