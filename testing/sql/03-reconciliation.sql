-- Run only when IDs are unique and non-null in both layers.
SELECT COUNT(*) AS joined_rows,
 COUNT_IF(r.transaction_id IS NULL OR c.transaction_id IS NULL) AS unmatched,
 COUNT_IF(r.transaction_id IS NOT NULL AND c.transaction_id IS NOT NULL AND CAST(r.sale_price AS DECIMAL(12,2)) IS DISTINCT FROM c.sale_price) AS price_mismatches,
 SUM(CAST(r.sale_price AS DECIMAL(12,2))) AS raw_revenue,
 SUM(c.sale_price) AS curated_revenue
FROM dataguard_raw.raw r FULL OUTER JOIN dataguard_curated.auction_transactions c ON r.transaction_id=c.transaction_id;
