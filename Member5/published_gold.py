"""Optional local Delta reader. Run inside Member 3's configured Spark session."""
from pathlib import Path
import sqlite3, json, csv
from decimal import Decimal
from tempfile import TemporaryDirectory

def export(spark, lakehouse, destination):
    root=Path(lakehouse).resolve()
    pointer=root/'_metadata/member3_published_gold.json'
    raw=pointer.read_bytes()
    gate=json.loads(raw)
    if (gate['status']!='PASS' or gate['critical_rejects']!=0 or
            gate['count_and_money_reconciled'] is not True):
        raise ValueError('Gold is blocked')
    gold=(root/'curated/gold'/gate['batch_id']).resolve()
    if gold.parent!=(root/'curated/gold').resolve() or Path(gate['gold_path']).resolve()!=gold:
        raise ValueError('Use the same mount path as the publication job')
    columns={'dim_clinics':'clinic_id city',
        'fact_appointments':'appointment_id clinic_id appointment_datetime appointment_status booking_channel',
        'fact_visits':'visit_id clinic_id patient_id',
        'fact_billing':'bill_id visit_id bill_date gross_amount discount_amount net_amount',
        'fact_payments':'payment_id bill_id payment_amount payment_status'}
    db=sqlite3.connect(':memory:')
    for name,fields in columns.items():
        cols=fields.split()
        df=spark.read.format('delta').load(str(gold/name)).select(*cols)
        db.execute(f"create table {name} ({cols[0]} text primary key not null,"+
                   ','.join(c+(' numeric' if c.endswith('_amount') else ' text') for c in cols[1:])+')')
        db.executemany(f"insert into {name} values ("+','.join('?' for c in cols)+')',
                       ([str(x) if x is not None else None for x in row] for row in df.toLocalIterator()))
    queries=Path(__file__).with_name('analytics.sql').read_text().split(';')
    dest=Path(destination).resolve()
    if dest.exists():
        raise FileExistsError(dest)
    with TemporaryDirectory(dir=dest.parent) as tmp:
        stage=Path(tmp)/'exports'
        stage.mkdir()
        for i,sql in enumerate(filter(str.strip,queries),1):
            cur=db.execute(sql)
            data=cur.fetchall()
            if i in (3,6) and sum(Decimal(str(r[-1])) for r in data)!=Decimal(gate['net_revenue']):
                raise ValueError('Revenue mismatch')
            if i==4 and sum(Decimal(str(r[2])) for r in data)!=Decimal(gate['successful_payments']):
                raise ValueError('Payment mismatch')
            with (stage/f'gold_{i}.csv').open('w',newline='',encoding='utf8') as f:
                writer=csv.writer(f)
                writer.writerow([x[0] for x in cur.description])
                writer.writerows(data)
        if raw!=pointer.read_bytes():
            raise ValueError('Publication changed while reading')
        stage.rename(dest)
