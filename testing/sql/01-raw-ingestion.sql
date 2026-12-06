SELECT COUNT(*) AS total_transactions FROM dataguard_raw.raw;
SELECT COUNT(*) AS total_records, COUNT(DISTINCT transaction_id) AS unique_ids,
 COUNT(transaction_id)-COUNT(DISTINCT transaction_id) AS duplicates,
 COUNT(*)-COUNT(transaction_id) AS null_ids FROM dataguard_raw.raw;
SELECT "$path" AS source_file, COUNT(*) AS apparent_rows FROM dataguard_raw.raw GROUP BY 1;
