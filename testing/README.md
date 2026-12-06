# DataGuard — article testing companion

Run from the repository root in a fresh sandbox. Follow the main README for [setup and deployment](../README.md#deployment), load the [runbook shell functions](../README.md#demonstration-runbook), and follow its [cleanup commands](../README.md#cleanup-and-costs) when finished. The `athena` function disables result reuse. Run one statement per Athena execution. For example, run the first raw ingestion check with `athena "$(sed -n '1p' testing/sql/01-raw-ingestion.sql)"`. Pass the remaining statements to `athena` individually or run them in the Athena console using `dataguard-workgroup`.

## Provenance

The three `dataguard-producer*.py` scripts are recovered from the original inventory. They retain the original region and stream defaults. The clean batch generates IDs 2–501 and uses the current year, so revenue and the number of integer prices may differ in later years.

The first-record sender and expanded SQL queries are reconstructed from the article and experiment details, not byte-for-byte historical files.

The final Glue ETL implementation is available in `../glue/auction_etl.py`.

The original pipeline was tested in AWS, but this packaged collection of testing scripts and queries has not been independently executed end to end.

## Sequence
1. On an empty sandbox, run `python testing/scripts/send-first-record.py --multiline` and `python testing/scripts/dataguard-producer.py`. Wait for Firehose delivery and run the crawler. Run SQL 01. The original test returned 513 apparent rows; field deserialisation failed. Identify the multiline object, copy it to quarantine, verify the copy, then delete only the original raw object. Run `python testing/scripts/send-first-record.py` once, wait for delivery, refresh crawler if needed, and repeat SQL 01. Expect 501 unique IDs. Alternatively skip the malformed test and send the compact first record directly.
2. Run the ETL and SQL 02, 03, 05 and 07. The final ETL resolves ChoiceTypes, so the historical silent loss is not expected on the fixed job. Original baseline revenue was £9,350,831.84 (2026 seed and first record). Original nine missing prices totalled £13,500.
3. Run `python testing/scripts/dataguard-producer-invalid.py` once. Wait for delivery and refresh crawler if needed. Run SQL 04: expect 507 rows, 506 unique IDs, one duplicate excess, one missing vehicle, one missing price, one negative price and one non-GBP currency. Run ETL: expect failure, 4/9 rules passed, and SNS if configured. SQL 05 should still show the clean baseline.
4. Run SQL 06 to identify the exact defective object(s). Inspect every row before moving anything; Firehose buffering may mix batches. Copy to quarantine, verify, then delete only the selected raw objects. Do not blindly retry partial Kinesis submissions. Run ETL twice and SQL 05 after each; compare aggregates. To repeat the rejection test, copy the quarantined defective batch back to its original raw location, run ETL, verify unchanged curated results, then remove the replayed raw copy while preserving quarantine.
5. Only after the defective batch is absent from raw, run `python testing/scripts/dataguard-producer-corrected.py` once. Wait for delivery, refresh crawler and run ETL. SQL 04 and 05 should show 507 unique IDs and no tested defects. Original final revenue £9,440,834.34 (baseline plus £90,002.50). Anomalies depend on evaluation history; four are not guaranteed.
6. Destroy the sandbox when finished. Never run these intentional failure tests on production streams.

The consolidated repository producer is an alternative to these historical scripts, not an additional ingestion step. Do not run both against the same dataset. The original console recovery tests are distinct from the CDK smoke tests.
