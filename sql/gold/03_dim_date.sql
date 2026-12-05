-- Gold Dimension: Date
CREATE OR REPLACE TABLE gold.dim_date AS
WITH distinct_dates AS (
    SELECT DISTINCT sale_date AS full_date
    FROM silver.sales
    WHERE sale_date IS NOT NULL
)
SELECT
    CAST(STRFTIME(full_date, '%Y%m%d') AS INTEGER) AS date_key,
    full_date,
    EXTRACT(YEAR FROM full_date)::INTEGER AS year,
    EXTRACT(QUARTER FROM full_date)::INTEGER AS quarter,
    EXTRACT(MONTH FROM full_date)::INTEGER AS month,
    STRFTIME(full_date, '%B') AS month_name,
    EXTRACT(WEEK FROM full_date)::INTEGER AS week_of_year,
    EXTRACT(ISODOW FROM full_date)::INTEGER AS day_of_week,
    STRFTIME(full_date, '%A') AS day_name,
    CASE WHEN EXTRACT(ISODOW FROM full_date) IN (6, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM distinct_dates
ORDER BY full_date;
