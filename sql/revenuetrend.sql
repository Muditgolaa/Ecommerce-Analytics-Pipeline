SELECT 
    year, 
    month, 
    totalrevenue AS total_revenue, 
    totalorders AS total_transactions
FROM ecommerce_db.curated_monthly
ORDER BY year, month;