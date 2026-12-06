SELECT COUNT(*) AS total_records, COUNT(DISTINCT transaction_id) AS unique_transactions,
 COUNT(*)-COUNT(DISTINCT transaction_id) AS difference,
 COUNT_IF(transaction_id IS NULL) AS null_transaction_ids,
 COUNT_IF(sale_price IS NULL) AS null_sale_prices,
 COUNT_IF(auction_timestamp IS NULL) AS null_timestamps FROM dataguard_curated.auction_transactions;
SELECT r.transaction_id, r.make, r.model, r.sale_price AS raw_sale_price, c.sale_price AS curated_sale_price
FROM dataguard_raw.raw r JOIN dataguard_curated.auction_transactions c ON r.transaction_id=c.transaction_id
WHERE c.sale_price IS NULL AND r.sale_price IS NOT NULL ORDER BY r.transaction_id;
