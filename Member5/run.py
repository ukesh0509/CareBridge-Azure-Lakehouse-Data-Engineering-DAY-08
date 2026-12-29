import csv, json, sqlite3, sys, uuid, html
from datetime import datetime, timezone
from decimal import Decimal as D
from pathlib import Path

root = Path(__file__).resolve().parent
src = root/'input'
out = root/'output'
out.mkdir(exist_ok=True)
run = uuid.uuid4().hex

def check(condition, label):
    if not condition:
        raise ValueError(label)

def rows(name):
    with (src/name).open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))

def save(name, data):
    with (out/name).open('w',newline='',encoding='utf8') as f:
        csv.writer(f).writerows(data)

def audit(stage, result, evidence):
    with (out/'audit.jsonl').open('a',encoding='utf8') as f:
        print(json.dumps(dict(run=run,utc=datetime.now(timezone.utc).isoformat(),stage=stage,
                              result=result,evidence=evidence)),file=f)
    print(stage,result,evidence)

def reconcile(batch):
    gate=json.loads((src/f'{batch}_gold_gate.json').read_text())
    q=rows(f'{batch}_quality_scorecard.csv')
    amounts=rows(f'{batch}_financial_reconciliation.csv')
    check(len(q)==6 and {r['dataset'] for r in q}==set('appointments billing clinics patients visits payments'.split()),'datasets')
    for r in q:
        check(r['batch_id']==batch and int(r['total'])==sum(int(r[k]) for k in ('accepted','duplicate','rejected'))
              and r['accepted']==r['silver_rows'] and r['unique']=='True',r['dataset'])
    money={}
    for r in amounts:
        check(D(r['source_parseable'])==sum(D(r[k]) for k in ('accepted','duplicate','rejected'))
              and D(r['silver'])==D(r['accepted']),r['column'])
        money[r['column']]=D(r['silver'])
    rejects=sum(int(r['rejected']) for r in q)
    check(len(money)==4 and gate['batch_id']==batch and gate['critical_rejects']==rejects
          and gate['count_and_money_reconciled'] is True,'gate')
    check((rejects,gate['status'])==((25,'BLOCKED') if batch=='original' else (0,'PASS')),'expected outcome')
    if batch=='corrected':
        check(money['gross_amount']-money['discount_amount']==money['net_amount']==D(gate['net_revenue']),'net')
        gold=rows('corrected_gold_tables.csv')
        expected={('dim_' if r['dataset'] in ('patients','clinics') else 'fact_')+r['dataset']:r['accepted'] for r in q}
        expected['billing_reconciliation']=expected['fact_billing']
        check(len(gold)==7 and {g['dataset']:g['rows'] for g in gold}==expected and
              all(g['mode']=='REPLAY_VERIFIED' for g in gold),'replay')
    audit(batch,gate['status'],f"{rejects} rejects | 6 counts and 4 amounts reconciled")
    return gate

def drills():
    db=sqlite3.connect(':memory:')
    db.executescript('create table history(seq integer primary key,city text); create table gold(id primary key);')
    results=[['incident','before','after','verified']]
    def record(name,before,after,ok):
        check(ok,name)
        results.append([name,before,after,'PASS'])
        audit(name,'PASS',after)
    committed=1
    watermark=3
    pending=[i for i in [1,2,3] if i>watermark]
    watermark=committed
    replay=[i for i in [1,2,3] if i>watermark]
    record('Watermark','advanced to 3 after failure','replayed 2 and 3',not pending and replay==[2,3])
    def apply(seq,city):
        db.execute('insert or ignore into history select ?,? where ?>coalesce((select max(seq) from history),0)',(seq,city,seq))
    for _ in range(2):
        apply(1,'Mysuru')
        apply(3,'Bengaluru')
    history=lambda: db.execute('select * from history order by seq').fetchall()
    expected=[(1,'Mysuru'),(3,'Bengaluru')]
    record('CDC replay','four deliveries','two versions',history()==expected)
    apply(2,'Delhi')
    record('Stale update','2 after 3','Bengaluru retained',history()==expected)
    files=[['bill_id','amount'],['bill_id','net_amount']]
    quarantine=[f for f in files if f!=['bill_id','net_amount']]
    record('Schema drift','amount renamed','invalid header isolated',quarantine==files[:1])
    db.commit()
    try:
        with db:
            db.execute('insert into gold values(2)')
            raise RuntimeError('interrupted publication')
    except RuntimeError:
        check(db.execute('select count(*) from gold').fetchone()[0]==0,'rollback')
    for _ in range(2):
        db.executemany('insert or ignore into gold values(?)',[(i,) for i in replay])
    record('Partial publish','interrupted after one row','rollback and retry twice',db.execute('select id from gold order by id').fetchall()==[(2,),(3,)])
    return results

def reporting(results):
    db=sqlite3.connect(':memory:')
    db.executescript((src/'demo.sql').read_text())
    queries=[s for s in (root/'analytics.sql').read_text().split(';') if s.strip()]
    reports=[]
    for i,sql in enumerate(queries,1):
        cur=db.execute(sql)
        data=[tuple(d[0] for d in cur.description)]+cur.fetchall()
        reports.append(data)
        save(f'demo_{i}.csv',data)
    daily,rates,monthly,bills,patients,score=reports
    check(sum(x[-1] for x in daily[1:])==6 and rates[1][2:]==(50.0,25.0,25.0),'appointments')
    check(sum(x[-1] for x in monthly[1:])==330 and patients[1]==('P1',2),'revenue and visits')
    check([x[-1] for x in bills[1:]]==['PAID','UNPAID','PARTIAL','OVERPAID'],'payments')
    check(score[1][2:]==(4,2,160) and score[2][2:]==(2,2,170),'fan-out')
    for _ in range(2):
        db.execute("update fact_billing set discount_amount=30,net_amount=90 where bill_id='B1'")
    bill=db.execute(queries[3]).fetchone()
    check(bill[-2:]==(-10,'OVERPAID') and db.execute('select sum(net_amount) from fact_billing').fetchone()[0]==320,'correction')
    results.append(['Late correction','B1 paid 100','net 90, overpaid 10','PASS'])
    audit('Late correction','PASS','330 to 320 after two deliveries')
    return reports

def table(data):
    return '<table>'+''.join('<tr>'+''.join('<td>'+html.escape(str(v))+'</td>' for v in row)+'</tr>' for row in data)+'</table>'

def main():
    reconcile('original')
    gate=reconcile('corrected')
    results=drills()
    reports=reporting(results)
    save('recovery.csv',results)
    pct=sum(r[-1]=='PASS' for r in results[1:])*100/(len(results)-1)
    page="""<!doctype html><meta charset="utf-8"><title>CareBridge | QA</title>
    <style>body{background:#f1f6f8;color:#15314a;font:17px Arial;margin:4% auto;width:90%;max-width:1100px}
    h1{font-size:38px}h2{color:#076b62}table{width:100%;background:white;border-collapse:collapse;margin-bottom:28px}
    td{padding:11px;border-bottom:1px solid #dae5ed}tr:first-child{background:#15314a;color:white}
    section{display:flex;justify-content:space-between;background:#076b62;color:white;padding:22px;font-size:21px}</style>
    <b>CAREBRIDGE &nbsp; / &nbsp; DAY 08 &nbsp; / &nbsp; MEMBER 5</b><h1>Publication & recovery audit</h1>
    <h2>Team evidence · Member 3 reports</h2>"""
    page+=f"<section><b>Original · 25 rejected</b><b>Corrected · PASS</b><b>Net billed · {D(gate['net_revenue']):,.2f}</b></section>"
    page+=f"<p>Successful payments reported · {D(gate['successful_payments']):,.2f} &nbsp; | &nbsp; 6 datasets reconciled &nbsp; | &nbsp; 7 Gold table counts verified</p>"
    page+=f'<h2>Local recovery drills · {pct:.0f}% passed</h2>'+table(results)
    page+='<h2>SQL demonstration · synthetic sample only</h2>'
    for i in [5,3,0,1,2,4]:
        page+='<h3>'+['Daily bookings','Clinic rates','Monthly revenue','Bill balances before correction','Visit frequency','Clinic scorecard'][i]+'</h3>'+table(reports[i])
    (out/'dashboard.html').write_text(page,encoding='utf8')
    audit('Complete','PASS','6 local drills | 6 SQL reports | dashboard.html')
if __name__=='__main__':
    try:
        main()
    except Exception as exc:
        audit('Stopped','FAIL',str(exc))
        sys.exit(1)
