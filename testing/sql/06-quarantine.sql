-- Identify candidate objects; TXN-0001 also exists in the clean baseline.
SELECT "$path" AS source_file, transaction_id, vehicle_id, sale_price, currency
FROM dataguard_raw.raw WHERE transaction_id IN ('TXN-0001','TXN-0502','TXN-0503','TXN-0504','TXN-0505','TXN-0506') ORDER BY source_file, transaction_id;
-- Replace the placeholder with the exact defective object path from the preceding results.
SELECT "$path" AS source_file, transaction_id, vehicle_id, sale_price, currency
FROM dataguard_raw.raw WHERE "$path" = 's3://YOUR-BUCKET/raw/EXACT-OBJECT-KEY' ORDER BY transaction_id;
