"""Synthetic data only. Run each mode once against a fresh sandbox."""
import argparse
import json
import random
from datetime import datetime, timezone, timedelta


def records(mode):
    rng = random.Random(42)
    now = datetime.now(timezone.utc)
    stamp = now.strftime('%Y-%m-%dT%H:%M:%SZ')
    def row(i, **changes):
        return dict(transaction_id=f'TXN-{i:04d}', vehicle_id=f'VEH-{i:04d}', make='BMW', model='320d', vehicle_year=2021, mileage=52000, fuel_type='Diesel', sale_price=17500.50, currency='GBP', auction_location='Manchester', auction_timestamp=stamp) | changes
    if mode == 'invalid':
        return [row(1, vehicle_id='VEH-0502'), row(502, vehicle_id=None), row(503, sale_price=None), row(504, sale_price=-2500), row(505, currency='USD'), row(506)]
    if mode == 'corrected':
        return [row(507, vehicle_id='VEH-0502'), row(502, vehicle_id='VEH-0507'), row(503), row(504, sale_price=2500.00), row(505), row(506)]
    vehicles = {'BMW':['320d','X3','520d'],'Audi':['A3','A4','Q5'],'Ford':['Focus','Fiesta','Puma'],'Volkswagen':['Golf','Polo','Tiguan'],'Toyota':['Yaris','Corolla','RAV4'],'Mercedes-Benz':['A-Class','C-Class','GLC'],'Hyundai':['i20','i30','Tucson'],'Kia':['Ceed','Sportage','Picanto']}
    result = [row(1, vehicle_year=2020, mileage=45000, sale_price=18500.00)]
    for i in range(2,502):
        make = rng.choice(list(vehicles)); year = rng.randint(2015,2025); age = 2026-year
        mileage = max(1000, age*rng.randint(5000,14000))
        price = round(max(1500,rng.randint(18000,42000)-age*1500-mileage*.04),2)
        result.append(row(i,make=make,model=rng.choice(vehicles[make]),vehicle_year=year,mileage=mileage,fuel_type=rng.choice(['Petrol','Diesel','Hybrid']),sale_price=price,currency='GBP',auction_location=rng.choice(['Manchester','Leeds','Birmingham','London','Bristol']),auction_timestamp=(now-timedelta(minutes=rng.randint(0,10080))).strftime('%Y-%m-%dT%H:%M:%SZ')))
    return result


def main():
    p=argparse.ArgumentParser(); p.add_argument('mode',choices=['clean','invalid','corrected']); p.add_argument('--region',default='eu-west-2'); p.add_argument('--stream',default='dataguard-auction-stream'); p.add_argument('--dry-run',action='store_true'); a=p.parse_args()
    rows=records(a.mode)
    if a.dry_run:
        for r in rows: print(json.dumps(r,separators=(',',':')))
        return
    import boto3
    client=boto3.client('kinesis',region_name=a.region)
    for start in range(0,len(rows),100):
        batch=rows[start:start+100]
        response=client.put_records(StreamName=a.stream,Records=[{'Data':json.dumps(r,separators=(',',':')).encode(),'PartitionKey':r['vehicle_id'] or r['transaction_id']} for r in batch])
        if response['FailedRecordCount']:
            print('Failed IDs:',[r['transaction_id'] for r,x in zip(batch,response['Records']) if 'ErrorCode' in x]); raise SystemExit('Partial submission. Inspect accepted records; do not blindly replay.')
        print(f'Accepted {len(batch)} records')

if __name__=='__main__': main()
