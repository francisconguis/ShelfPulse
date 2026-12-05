-- Gold Dimension: Stores
CREATE OR REPLACE TABLE gold.dim_store AS
SELECT
    ROW_NUMBER() OVER (ORDER BY store_id) AS store_key,
    store_id,
    store_name,
    channel,
    region,
    city,
    updated_at
FROM silver.stores;
