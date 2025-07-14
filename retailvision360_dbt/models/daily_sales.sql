SELECT
    DATE(timestamp) AS sale_date,
    COUNT(*) AS total_sales,
    SUM(price) AS total_revenue,
    AVG(price) AS avg_price
FROM public.sales_stream
GROUP BY DATE(timestamp)
ORDER BY sale_date
