SELECT 
    customerid,
    MAX(CAST(year AS INT) * 100 + CAST(month AS INT)) AS recency,
    COUNT(DISTINCT invoiceNo) AS frequency,
    ROUND(SUM(revenue), 2) AS monetary
FROM ecommerce_db.curated_transactions
GROUP BY customerid
ORDER BY monetary DESC;