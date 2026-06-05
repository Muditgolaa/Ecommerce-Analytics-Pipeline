SELECT 
    customerid,
    ROUND(SUM(revenue), 2) AS total_revenue,
    COUNT(*) AS total_orders
FROM ecommerce_db.curated_transactions
GROUP BY customerid
ORDER BY total_revenue DESC
LIMIT 10;