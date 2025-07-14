SELECT 
	product_id,
	COUNT (*) AS total_sales,
	SUM (price) AS total_revenue,
	AVG (price) AS avg_price
FROM public.sales_stream
GROUP BY product_id
ORDER BY total_revenue DESC 
LIMIT 10