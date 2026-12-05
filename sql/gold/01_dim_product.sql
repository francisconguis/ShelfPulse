-- Gold Dimension: Products
CREATE OR REPLACE TABLE gold.dim_product AS
SELECT
    ROW_NUMBER() OVER (ORDER BY sku) AS product_key,
    sku,
    product_name,
    brand,
    category,
    unit_price AS list_price_php,
    updated_at
FROM silver.products;
