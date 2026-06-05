SELECT 
    description,
    ROUND(SUM(revenue), 2) AS total_revenue,
    SUM(quantity) AS total_units_sold
FROM ecommerce_db.curated_transactions
GROUP BY description
ORDER BY total_revenue DESC
LIMIT 20;