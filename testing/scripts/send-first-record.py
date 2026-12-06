"""Send the original synthetic first record. Use multiline only to reproduce the SerDe failure."""
import argparse
import json
import boto3
p = argparse.ArgumentParser()
p.add_argument('--multiline', action='store_true')
p.add_argument('--region', default='eu-west-2')
p.add_argument('--stream', default='dataguard-auction-stream')
a = p.parse_args()
record = dict(transaction_id='TXN-0001', vehicle_id='VEH-0001', make='BMW', model='320d', vehicle_year=2020, mileage=45000, fuel_type='Diesel', sale_price=18500.00, currency='GBP', auction_location='Manchester', auction_timestamp='2026-11-29T10:00:00Z')
print(boto3.client('kinesis', region_name=a.region).put_record(StreamName=a.stream, PartitionKey=record['vehicle_id'], Data=json.dumps(record, indent=2 if a.multiline else None).encode()))
