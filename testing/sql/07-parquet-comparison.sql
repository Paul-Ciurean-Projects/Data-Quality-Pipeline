SELECT make, COUNT(*) AS total_vehicles, SUM(CAST(sale_price AS DECIMAL(12,2))) AS total_revenue,
 ROUND(AVG(sale_price),2) AS average_sale_price FROM dataguard_raw.raw GROUP BY make ORDER BY total_revenue DESC;
SELECT make, COUNT(*) AS total_vehicles, SUM(CAST(sale_price AS DECIMAL(12,2))) AS total_revenue,
 ROUND(AVG(sale_price),2) AS average_sale_price FROM dataguard_curated.auction_transactions GROUP BY make ORDER BY total_revenue DESC;
