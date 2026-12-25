--which products need to be restocked right now?
--threshold = average daily demand so far x 2 days
--CRITICAL = shelf is already empty, WARNING = less than 2 days of stock left
WITH product_stock AS (
SELECT product_id,
product_name,
MIN(stock_remaining) AS current_stock,
ROUND(SUM(quantity) * 2.0 / (SELECT MAX(day_number) FROM sales_clean), 0) AS reorder_threshold,
SUM(lost_revenue) AS lost_revenue_so_far
FROM sales_clean
GROUP BY product_id, product_name
)
SELECT product_id,
product_name,
current_stock,
reorder_threshold,
lost_revenue_so_far,
CASE
WHEN current_stock = 0 THEN 'CRITICAL'
WHEN current_stock < reorder_threshold THEN 'WARNING'
ELSE 'OK'
END AS alert_status
FROM product_stock
ORDER BY CASE alert_status WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END,
lost_revenue_so_far DESC;
