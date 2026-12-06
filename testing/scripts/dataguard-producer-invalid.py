
import boto3
import json
from datetime import datetime, timezone

kinesis = boto3.client("kinesis", region_name="eu-west-2")

STREAM_NAME = "dataguard-auction-stream"

timestamp = datetime.now(timezone.utc).strftime(
    "%Y-%m-%dT%H:%M:%SZ"
)

def create_transaction(transaction_id, vehicle_id, **overrides):
    record = {
        "transaction_id": transaction_id,
        "vehicle_id": vehicle_id,
        "make": "BMW",
        "model": "320d",
        "vehicle_year": 2021,
        "mileage": 52000,
        "fuel_type": "Diesel",
        "sale_price": 17500.50,
        "currency": "GBP",
        "auction_location": "Manchester",
        "auction_timestamp": timestamp
    }

    record.update(overrides)
    return record

transactions = [
    # Defect 1: Duplicate transaction ID
    create_transaction("TXN-0001", "VEH-0502"),

    # Defect 2: Missing vehicle ID
    create_transaction("TXN-0502", None),

    # Defect 3: Missing sale price
    create_transaction("TXN-0503", "VEH-0503",
                       sale_price=None),

    # Defect 4: Negative sale price
    create_transaction("TXN-0504", "VEH-0504",
                       sale_price=-2500.00),

    # Defect 5: Unexpected currency
    create_transaction("TXN-0505", "VEH-0505",
                       currency="USD"),

    # Valid control record
    create_transaction("TXN-0506", "VEH-0506")
]

records = [
    {
        "Data": json.dumps(transaction).encode("utf-8"),
        "PartitionKey": transaction["vehicle_id"]
                        or transaction["transaction_id"]
    }
    for transaction in transactions
]

response = kinesis.put_records(
    StreamName=STREAM_NAME,
    Records=records
)

failed = response["FailedRecordCount"]

print("DATAGUARD | Failure injection test")
print(f"Records submitted: {len(records)}")
print(f"Records accepted: {len(records) - failed}")
print(f"Records failed: {failed}")

for transaction, result in zip(
    transactions, response["Records"]
):
    status = result.get("ErrorCode", "ACCEPTED")
    print(f"{transaction['transaction_id']} | {status}")

