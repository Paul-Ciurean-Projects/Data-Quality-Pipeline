SELECT COUNT(*) AS total_records, COUNT(DISTINCT transaction_id) AS unique_transactions,
 COUNT(transaction_id)-COUNT(DISTINCT transaction_id) AS duplicate_records,
 COUNT_IF(transaction_id IS NULL) AS missing_transaction_ids,
 COUNT_IF(vehicle_id IS NULL) AS missing_vehicle_ids,
 COUNT_IF(sale_price IS NULL) AS missing_prices,
 COUNT_IF(sale_price <= 0) AS invalid_prices,
 COUNT_IF(currency IS NULL) AS missing_currencies,
 COUNT_IF(currency <> 'GBP') AS invalid_currencies,
 COUNT_IF(auction_timestamp IS NULL) AS missing_timestamps,
 SUM(CAST(sale_price AS DECIMAL(12,2))) AS total_revenue
FROM dataguard_curated.auction_transactions;
