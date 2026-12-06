import boto3
import json
import random
import base64
from datetime import datetime, timezone, timedelta

random.seed(42)

kinesis = boto3.client("kinesis", region_name="eu-west-2")
stream_name = "dataguard-auction-stream"

vehicles = {
    "BMW": ["320d", "X3", "520d"],
    "Audi": ["A3", "A4", "Q5"],
    "Ford": ["Focus", "Fiesta", "Puma"],
    "Volkswagen": ["Golf", "Polo", "Tiguan"],
    "Toyota": ["Yaris", "Corolla", "RAV4"],
    "Mercedes-Benz": ["A-Class", "C-Class", "GLC"],
    "Hyundai": ["i20", "i30", "Tucson"],
    "Kia": ["Ceed", "Sportage", "Picanto"]
}

locations = [
    "Manchester", "Leeds", "Birmingham",
    "London", "Bristol"
]

fuel_types = ["Petrol", "Diesel", "Hybrid"]

records = []
now = datetime.now(timezone.utc)

for i in range(2, 502):
    make = random.choice(list(vehicles))
    year = random.randint(2015, 2025)
    age = now.year - year

    mileage = max(
        1000,
        int(age * random.randint(5000, 14000))
    )

    price = round(max(
        1500,
        random.randint(18000, 42000)
        - age * 1500
        - mileage * 0.04
    ), 2)

    vehicle_id = f"VEH-{i:04d}"

    transaction = {
        "transaction_id": f"TXN-{i:04d}",
        "vehicle_id": vehicle_id,
        "make": make,
        "model": random.choice(vehicles[make]),
        "vehicle_year": year,
        "mileage": mileage,
        "fuel_type": random.choice(fuel_types),
        "sale_price": price,
        "currency": "GBP",
        "auction_location": random.choice(locations),
        "auction_timestamp": (
            now - timedelta(
                minutes=random.randint(0, 10080)
            )
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
    }

    records.append({
        "Data": json.dumps(transaction).encode("utf-8"),
        "PartitionKey": vehicle_id
    })

successful = 0

for start in range(0, len(records), 100):
    batch = records[start:start + 100]

    response = kinesis.put_records(
        StreamName=stream_name,
        Records=batch
    )

    failed = response["FailedRecordCount"]
    successful += len(batch) - failed

    print(
        f"Batch {start // 100 + 1}: "
        f"{len(batch) - failed} successful, "
        f"{failed} failed"
    )

print(f"\nTotal successful: {successful}/{len(records)}")
