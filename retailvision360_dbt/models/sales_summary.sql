SELECT
    store_id,
    count(*) AS total_sales,
    SUM(price) AS total_revenue,
    AVG(price) AS avg_price
FROM public.sales_stream GROUP BY store_id