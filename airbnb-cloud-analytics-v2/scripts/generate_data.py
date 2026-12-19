"""Generate schema-compatible synthetic CSVs; standard library only."""
import argparse, csv, random, uuid
from pathlib import Path
from datetime import datetime, timedelta

ROOT = Path(__file__).resolve().parents[1]
TABLES = ('hosts', 'listings', 'bookings')
def read(folder, name):
    with (folder / f'{name}.csv').open(newline='', encoding='utf-8') as f:
        r = csv.DictReader(f)
        return r.fieldnames, list(r)
def write(folder, name, fields, rows):
    with (folder / f'{name}.csv').open('w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=fields); w.writeheader(); w.writerows(rows)
def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--scenario', choices=['full','incremental','duplicates','late','invalid','conflict'], default='full')
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--base', type=Path, default=ROOT/'data/sample')
    p.add_argument('--hosts', type=int, default=200); p.add_argument('--listings', type=int, default=500); p.add_argument('--bookings', type=int, default=5000)
    p.add_argument('--seed', type=int, default=42)
    a=p.parse_args(); rng=random.Random(a.seed)
    if min(a.hosts,a.listings,a.bookings)<1: p.error('counts must be positive')
    data={n:read(a.base,n) for n in TABLES}
    stamp='2025-12-26 14:15:54.011160'
    def bid(): return str(uuid.UUID(int=rng.getrandbits(128),version=4))
    def booking(i,ts):
        nights=rng.randint(1,14)
        return dict(booking_id=bid(),listing_id=i,booking_date='2025-12-01',nights_booked=nights,booking_amount=rng.randint(50,300),cleaning_fee=rng.randint(10,80),service_fee=rng.randint(5,40),booking_status=rng.choice(['confirmed','cancelled']),created_at=ts)
    if a.scenario=='full':
        h=[dict(host_id=i,host_name=f'Synthetic Host {i}',host_since='2020-01-01',is_superhost=rng.choice(['True','False']),response_rate=rng.randint(0,100),created_at=stamp) for i in range(1,a.hosts+1)]
        l=[dict(listing_id=i,host_id=rng.randint(1,a.hosts),property_type=rng.choice(['House','Condo','Apartment']),room_type=rng.choice(['Entire home','Private room']),city=rng.choice(['Mumbai','Delhi','Bengaluru']),country='India',accommodates=rng.randint(1,8),bedrooms=rng.randint(1,4),bathrooms=rng.randint(1,3),price_per_night=rng.randint(50,300),created_at=stamp) for i in range(1,a.listings+1)]
        b=[booking(rng.randint(1,a.listings),stamp) for _ in range(a.bookings)]
    else:
        old_h,old_l,old_b=(data[n][1] for n in TABLES)
        latest=max(datetime.fromisoformat(r['created_at']) for n in TABLES for r in data[n][1]); ts=str(latest+timedelta(days=2)); mid=str(latest+timedelta(days=1))
        h,l,b=[],[],[]
        if a.scenario=='incremental':
            h=[dict(old_h[0],response_rate=str((int(old_h[0]['response_rate'])+1)%101),created_at=ts)]
            l=[dict(old_l[0],price_per_night=str(int(old_l[0]['price_per_night'])+10),created_at=ts)]
            b=[booking(old_l[0]['listing_id'],ts),dict(old_b[0],booking_status='cancelled' if old_b[0]['booking_status']=='confirmed' else 'confirmed',created_at=ts)]
        elif a.scenario=='duplicates': h=[old_h[0]]*2; l=[old_l[0]]*2; b=[old_b[0]]*2
        elif a.scenario=='late': b=[booking(old_l[0]['listing_id'],mid)]
        elif a.scenario=='invalid': b=[dict(booking(old_l[0]['listing_id'],ts),nights_booked=-1,listing_id=-999)]
        elif a.scenario=='conflict': h=[dict(old_h[0],response_rate='0',created_at=ts),dict(old_h[0],response_rate='100',created_at=ts)]
    a.output.mkdir(parents=True,exist_ok=False)
    for n,rows in zip(TABLES,(h,l,b)): write(a.output,n,data[n][0],rows)
    print({n:len(rows) for n,rows in zip(TABLES,(h,l,b))})
if __name__=='__main__': main()
