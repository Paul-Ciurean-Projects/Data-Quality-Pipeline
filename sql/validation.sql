-- Run in dataguard-workgroup. Disable result reuse.
SELECT count(*) AS total_records, count(DISTINCT transaction_id) AS unique_transactions,
 count(*)-count(DISTINCT transaction_id) AS duplicate_records,
 count_if(vehicle_id IS NULL) AS missing_vehicle_ids,
 count_if(sale_price IS NULL) AS missing_prices,
 count_if(sale_price <= 0) AS invalid_prices,
 count_if(currency <> 'GBP') AS invalid_currencies,
 count_if(auction_timestamp IS NULL) AS missing_timestamps,
 sum(sale_price) AS total_revenue
FROM dataguard_curated.auction_transactions;

SELECT "$path" AS source_file, transaction_id, vehicle_id, sale_price, currency
FROM dataguard_raw.raw WHERE transaction_id IN ('TXN-0001','TXN-0502','TXN-0503','TXN-0504','TXN-0505','TXN-0506')
ORDER BY transaction_id;

SELECT make, count(*) AS vehicles, sum(cast(sale_price AS decimal(12,2))) AS revenue
FROM dataguard_raw.raw GROUP BY make ORDER BY revenue DESC;
SELECT make, count(*) AS vehicles, sum(sale_price) AS revenue
FROM dataguard_curated.auction_transactions GROUP BY make ORDER BY revenue DESC;
