-- Gold Mart: Sales by Region and Channel
CREATE OR REPLACE TABLE gold.sales_by_region_channel AS
SELECT
    st.region,
    f.channel,
    COUNT(DISTINCT f.store_id) AS active_stores,
    COUNT(DISTINCT f.transaction_id) AS transaction_count,
    SUM(f.quantity) AS total_units,
    ROUND(SUM(f.gross_amount), 2) AS total_revenue_php,
    ROUND(AVG(f.gross_amount), 2) AS avg_order_value_php
FROM gold.fact_sales f
INNER JOIN gold.dim_store st ON f.store_key = st.store_key
GROUP BY st.region, f.channel
ORDER BY total_revenue_php DESC;
