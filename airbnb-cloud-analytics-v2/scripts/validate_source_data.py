"""Validate a full CSV batch offline; delta FK checks belong in dbt."""
import argparse, csv
from pathlib import Path
from datetime import datetime

def validate(folder):
    tables={}; errors=[]
    for name in ('hosts','listings','bookings'):
        with (folder/f'{name}.csv').open(newline='',encoding='utf-8') as f: tables[name]=list(csv.DictReader(f))
    for name,rows in tables.items():
        key=name[:-1]+'_id'; versions={}
        for i,r in enumerate(rows,2):
            try:
                assert r[key] and r['created_at']; datetime.fromisoformat(r['created_at'])
                k=(r[key],r['created_at']); assert k not in versions or versions[k]==r; versions[k]=r
                if name=='hosts': assert 0<=int(r['response_rate'])<=100 and r['host_name'].strip() and r['is_superhost'].lower() in ('true','false')
                elif name=='listings': assert int(r['price_per_night'])>0 and int(r['accommodates'])>0 and min(int(r['bedrooms']),int(r['bathrooms']))>=0
                else: assert int(r['nights_booked'])>0 and min(float(r[x]) for x in ('booking_amount','cleaning_fee','service_fee'))>=0 and r['booking_status'] in ('confirmed','cancelled')
            except (AssertionError,ValueError,KeyError,TypeError): errors.append(f'{name}:{i}: invalid record or conflicting version')
    return tables,errors
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('folder',type=Path); p.add_argument('--delta',action='store_true'); a=p.parse_args(); t,e=validate(a.folder)
    if not a.delta:
        for child,parent,key in [('listings','hosts','host_id'),('bookings','listings','listing_id')]:
            keys={r[key] for r in t[parent]}; e.extend(f'{child}: orphan {r[key]}' for r in t[child] if r[key] not in keys)
    print({k:len(v) for k,v in t.items()}); print('\n'.join(e[:20]) if e else 'PASS'); raise SystemExit(bool(e))
