import boto3
import json
from datetime import datetime, timezone

kinesis = boto3.client("kinesis", region_name="eu-west-2")

stream_name = "dataguard-auction-stream"

base_record = {
    "make": "BMW",
    "model": "320d",
    "vehicle_year": 2021,
    "mileage": 52000,
    "fuel_type": "Diesel",
    "sale_price": 17500.50,
    "currency": "GBP",
    "auction_location": "Manchester",
    "auction_timestamp": datetime.now(timezone.utc).isoformat()
}

corrections = [
    {"transaction_id": "TXN-0507", "vehicle_id": "VEH-0502"},
    {"transaction_id": "TXN-0502", "vehicle_id": "VEH-0507"},
    {"transaction_id": "TXN-0503", "vehicle_id": "VEH-0503"},
    {"transaction_id": "TXN-0504", "vehicle_id": "VEH-0504",
     "sale_price": 2500.00},
    {"transaction_id": "TXN-0505", "vehicle_id": "VEH-0505"},
    {"transaction_id": "TXN-0506", "vehicle_id": "VEH-0506"}
]

records = []

for correction in corrections:
    record = {**base_record, **correction}

    records.append({
        "Data": json.dumps(record).encode("utf-8"),
        "PartitionKey": record["vehicle_id"]
    })

    print(
        f"Prepared: {record['transaction_id']} | "
        f"{record['vehicle_id']} | "
        f"{record['sale_price']:.2f} GBP"
    )

response = kinesis.put_records(
    StreamName=stream_name,
    Records=records
)

failed = response["FailedRecordCount"]

print("\nDATAGUARD - CORRECTED BATCH REPLAY")
print(f"Submitted: {len(records)}")
print(f"Accepted: {len(records) - failed}")
print(f"Failed: {failed}")

if failed:
    print(json.dumps(response["Records"], indent=2, default=str))
    raise RuntimeError("Partial replay failure. Do not blindly retry.")

print("Replay completed successfully.")
