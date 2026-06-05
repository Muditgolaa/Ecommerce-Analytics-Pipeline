SELECT 
    country,
    ROUND(SUM(revenue), 2) AS total_revenue,
    COUNT(DISTINCT customerid) AS unique_customers
FROM ecommerce_db.curated_transactions
GROUP BY country
ORDER BY total_revenue DESC;