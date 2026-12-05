-- Gold Fact: Sales
CREATE OR REPLACE TABLE gold.fact_sales AS
SELECT
    s.transaction_id,
    d.date_key,
    p.product_key,
    st.store_key,
    s.sale_date,
    s.sku,
    s.store_id,
    s.channel,
    s.quantity,
    s.unit_price,
    s.gross_amount,
    s.source_file,
    s.run_id
FROM silver.sales s
INNER JOIN gold.dim_product p ON s.sku = p.sku
INNER JOIN gold.dim_store st ON s.store_id = st.store_id
INNER JOIN gold.dim_date d ON s.sale_date = d.full_date;
