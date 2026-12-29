"""Standalone CareBridge Member 3 snapshot transformation. Requires Spark + Delta."""
import argparse, csv, json, re, sys, time, traceback
from datetime import datetime, timezone
from pathlib import Path
from decimal import Decimal
from src.member3_contract import FIELDS, KEY, MONEY, DATES, TIMES, STATUS, REFS, MONTH, PART, preflight, write_json

def spark_session():
    from pyspark.sql import SparkSession
    spark=(SparkSession.builder.appName("CareBridge-Member3")
           .config("spark.sql.session.timeZone","UTC")
           .config("spark.sql.shuffle.partitions","8")
           .config("spark.sql.adaptive.enabled","true")
           .config("spark.sql.ansi.enabled","true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark

def metrics(df, name):
    from pyspark.sql import functions as F
    result=df.agg(F.count("*").alias("rows"),*[F.coalesce(F.sum(c),F.lit(0)).alias(c) for c in MONEY.get(name,[])]).first().asDict()
    return result

def equal_metrics(a,b):
    return all(a[k]==b[k] for k in a)

def write_snapshot(spark, df, path, partition=None):
    """Immutable table per batch; exact rerun verifies content instead of appending."""
    path=Path(path)
    if (path/"_delta_log").exists():
        old=spark.read.format("delta").load(str(path))
        # Partitioned Delta readers may reorder the partition field.
        if set(old.columns)!=set(df.columns): raise RuntimeError(f"Existing schema changed: {path}")
        old=old.select(*df.columns)
        if old.exceptAll(df).limit(1).count() or df.exceptAll(old).limit(1).count():
            raise RuntimeError(f"Existing snapshot differs: {path}; use a new batch ID")
        return old,"REPLAY_VERIFIED"
    writer=df.write.format("delta").mode("errorifexists")
    if partition: writer=writer.partitionBy(partition)
    writer.save(str(path))
    return spark.read.format("delta").load(str(path)),"CREATED"

def normalize(spark, raw, name, parents):
    from pyspark.sql import functions as F, Window
    cols=FIELDS[name]; key=KEY[name]
    df=raw.withColumn("_raw_json",F.to_json(F.struct(*[F.col(c) for c in raw.columns]),{"ignoreNullFields":"false"}))
    df=df.withColumn("_row_hash",F.sha2("_raw_json",256))
    for c in cols:
        df=df.withColumn(c,F.trim(F.col(c)))
        if c.endswith("_id"): df=df.withColumn(c,F.upper(F.col(c)))
    for c in STATUS.get(name,{}):
        df=df.withColumn(c,F.regexp_replace(F.upper(F.col(c)),r"[\s-]+","_"))
    for c in DATES.get(name,[]):
        df=df.withColumn(c,F.expr(f"try_cast({c} AS DATE)"))
    for c in TIMES.get(name,[]):
        df=df.withColumn(c,F.coalesce(*[F.try_to_timestamp(F.col(c),F.lit(fmt)) for fmt in ("yyyy-MM-dd HH:mm:ss","yyyy/MM/dd HH:mm","dd-MM-yyyy HH:mm:ss","yyyy-MM-dd'T'HH:mm:ss")]))
    for c in MONEY.get(name,[]):
        df=df.withColumn(c,F.when(F.col(c).rlike(r"^[+-]?\d+(\.\d{1,2})?$"),F.expr(f"try_cast({c} AS DECIMAL(18,2))")))
    rules=[]
    def rule(condition,code): rules.append(F.when(F.coalesce(condition,F.lit(True)),F.lit(code)))
    for c in [key,*REFS.get(name,{}).keys()]:
        rule(F.col(c).isNull() | (F.col(c)==""), "MISSING_KEY:"+c)
    for c in DATES.get(name,[])+TIMES.get(name,[]):
        year=1900 if c=="date_of_birth" else 2020
        rule(F.col(c).isNull() | (F.year(c)<year) | (F.year(c)>2100),"INVALID_DATE:"+c)
    for c, allowed in STATUS.get(name,{}).items():
        rule(~F.col(c).isin(*allowed),"INVALID_CODE:"+c)
    for c in MONEY.get(name,[]):
        rule(F.col(c).isNull() | (F.col(c)<0),"INVALID_AMOUNT:"+c)
    if name=="patients": rule(F.col("date_of_birth")>F.col("registration_date"),"DOB_AFTER_REGISTRATION")
    if name=="billing":
        rule((F.col("discount_amount")>F.col("gross_amount")) | (F.col("net_amount")!=F.col("gross_amount")-F.col("discount_amount")),"INVALID_BILL_ARITHMETIC")
    for fk,parent in REFS.get(name,{}).items():
        marker="_ref_"+fk
        lookup=parents[parent].select(F.col(KEY[parent]).alias(fk),F.lit(1).alias(marker))
        if parent=="clinics": lookup=F.broadcast(lookup)
        df=df.join(lookup,fk,"left")
        rule(F.col(marker).isNull(),"UNKNOWN_REFERENCE:"+fk)
    if name=="visits":
        ap=parents["appointments"].select("appointment_id",F.col("patient_id").alias("_apt_patient"),F.col("clinic_id").alias("_apt_clinic"))
        df=df.join(ap,"appointment_id","left")
        rule((F.col("patient_id")!=F.col("_apt_patient")) | (F.col("clinic_id")!=F.col("_apt_clinic")),"VISIT_APPOINTMENT_KEY_MISMATCH")
    df=df.withColumn("_reason",F.concat_ws("|",*rules)).select(*cols,"_raw_json","_row_hash","_reason").localCheckpoint(eager=True)
    rejected=df.filter(F.col("_reason")!="")
    valid=df.filter(F.col("_reason")=="")
    order=[F.col("updated_at").desc()] if "updated_at" in cols else []
    # Hash gives a stable tie break for identical timestamps; exact identical rows are interchangeable.
    ranked=valid.withColumn("_rn",F.row_number().over(Window.partitionBy(key).orderBy(*order,F.col("_row_hash").desc()))).localCheckpoint(eager=True)
    duplicates=ranked.filter(F.col("_rn")>1)
    accepted=ranked.filter(F.col("_rn")==1).select(*cols,"_row_hash")
    if name in MONTH: accepted=accepted.withColumn(PART[name],F.date_format(MONTH[name],"yyyy-MM"))
    return df,rejected,duplicates,accepted

def gold_frames(silver):
    from pyspark.sql import functions as F
    g={
      "dim_clinics":silver["clinics"].drop("_row_hash"),
      "dim_patients":silver["patients"].drop("full_name","date_of_birth","_row_hash"),
      "fact_appointments":silver["appointments"].drop("_row_hash"),
      "fact_visits":silver["visits"].drop("_row_hash"),
      "fact_billing":silver["billing"].drop("_row_hash"),
      "fact_payments":silver["payments"].drop("_row_hash","payment_reference"),
    }
    payments=g["fact_payments"].groupBy("bill_id").agg(F.sum(F.when(F.col("payment_status")=="SUCCESS",F.col("payment_amount")).otherwise(F.lit(0))).alias("successful_paid"))
    rec=g["fact_billing"].join(payments,"bill_id","left").withColumn("successful_paid",F.coalesce("successful_paid",F.lit(0).cast("decimal(18,2)")))
    rec=(rec.withColumn("balance",F.col("net_amount")-F.col("successful_paid"))
         .withColumn("reconciliation_status",F.when(F.col("balance")<0,"OVERPAID").when(F.col("balance")==0,"SETTLED").when(F.col("successful_paid")==0,"UNPAID").otherwise("PARTIALLY_PAID")))
    g["billing_reconciliation"]=rec
    return g

def csv_report(path,rows):
    if not rows: return
    with Path(path).open("w",encoding="utf-8",newline="") as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)

def performance_demo(spark,silver,report):
    from pyspark.sql import functions as F
    a=silver["appointments"].select("appointment_id","clinic_id")
    c=silver["clinics"].select("clinic_id","region")
    old=spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    aqe=spark.conf.get("spark.sql.adaptive.enabled")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold","-1")
    spark.conf.set("spark.sql.adaptive.enabled","false")
    try:
        a=a.cache(); c=c.cache(); a.count(); c.count()
        results=[]; expected=None
        for label,right in [("shuffle",c.hint("merge")),("broadcast",F.broadcast(c))]:
            q=a.join(right,"clinic_id").groupBy("region").count()
            plan=q._jdf.queryExecution().executedPlan().toString()
            (report/(label+"_plan.txt")).write_text(plan,encoding="utf-8")
            times=[]
            for _ in range(3):
                t=time.perf_counter(); rows=sorted((r.region,r["count"]) for r in q.collect()); times.append(time.perf_counter()-t)
            if expected is not None and rows!=expected: raise RuntimeError("Performance results differ")
            expected=rows
            results.append({"approach":label,"median_seconds":round(sorted(times)[1],4),"joined_rows":sum(v for _,v in rows),"samples":";".join(f"{v:.4f}" for v in times)})
        csv_report(report/"performance_comparison.csv",results)
        print("PERFORMANCE:",results,flush=True)
    finally:
        a.unpersist(); c.unpersist()
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold",old)
        spark.conf.set("spark.sql.adaptive.enabled",aqe)

def run(args,report):
    from pyspark.sql import functions as F
    source=Path(args.input).resolve(); root=Path(args.output_root).resolve()
    if root==source or source in root.parents: raise ValueError("Output root must be outside source directory")
    manifest=preflight(source,args.allow_source_note)
    write_json(report/"source_manifest.json",manifest)
    batch=root/"_metadata"/"member3_batches"/(args.batch_id+".json")
    if batch.exists() and json.loads(batch.read_text())!=manifest:
        raise ValueError("Batch ID already associated with different source bytes/schema")
    write_json(batch,manifest)
    spark=spark_session()
    score=[]; financial=[]; silver={}; modes=[]; reasons=[]
    try:
        for name,cols in FIELDS.items():
            m=manifest[name]
            raw=spark.read.option("header",True).option("mode","FAILFAST").option("multiLine",True).csv(str(source/m["file"]))
            if raw.count()!=m["rows"]: raise RuntimeError(f"Source row count changed: {name}")
            raw,mode=write_snapshot(spark,raw,root/"landing"/"bronze_delta"/args.batch_id/name)
            modes.append({"dataset":name,"layer":"bronze","mode":mode})
            all_rows,rejected,duplicates,accepted=normalize(spark,raw,name,silver)
            accepted=accepted.withColumn("source_batch_id",F.lit(args.batch_id)).withColumn("source_file",F.lit(m["file"]))
            totals,rej,dup,acc=[metrics(d,name) for d in (all_rows,rejected,duplicates,accepted)]
            late=0
            if "updated_at" in cols:
                # Count latest accepted rows with a strictly earlier valid version (late-update proxy).
                prior=duplicates.groupBy(KEY[name]).agg(F.min("updated_at").alias("_prior"))
                late=accepted.join(prior,KEY[name],"inner").filter(F.col("updated_at")>F.col("_prior")).count()
            for row in rejected.select(F.explode(F.split("_reason",r"\|")).alias("reason")).groupBy("reason").count().collect():
                reasons.append({"dataset":name,"reason":row.reason,"rows":row["count"],"severity":"CRITICAL"})
            if dup["rows"]: reasons.append({"dataset":name,"reason":"SUPERSEDED_DUPLICATE","rows":dup["rows"],"severity":"WARNING"})
            if name=="billing":
                # Compare latest accepted correction to earliest valid superseded version.
                from pyspark.sql import Window
                earlier=(duplicates.withColumn("_old_rank",F.row_number().over(Window.partitionBy("bill_id").orderBy(F.col("updated_at").asc(),F.col("_row_hash").asc()))).filter(F.col("_old_rank")==1).select("bill_id",F.col("net_amount").alias("prior_net"),F.col("updated_at").alias("prior_updated_at")))
                adjustments=(accepted.join(earlier,"bill_id").filter(F.col("updated_at")>F.col("prior_updated_at")).select("bill_id","prior_net",F.col("net_amount").alias("latest_net"),(F.col("net_amount")-F.col("prior_net")).alias("net_change"),"prior_updated_at","updated_at"))
                csv_report(report/"billing_adjustments.csv",[r.asDict() for r in adjustments.orderBy("bill_id").collect()])
            quarantine=(rejected.select(F.col(KEY[name]).alias("record_key"),"_raw_json","_row_hash",F.col("_reason").alias("reason"))
                .unionByName(duplicates.select(F.col(KEY[name]).alias("record_key"),"_raw_json","_row_hash",F.lit("SUPERSEDED_DUPLICATE").alias("reason")))
                .withColumn("source_file",F.lit(m["file"])).withColumn("source_batch_id",F.lit(args.batch_id)))
            _,mode=write_snapshot(spark,quarantine,root/"quarantine"/args.batch_id/name)
            stored,mode=write_snapshot(spark,accepted,root/"validated"/"silver"/args.batch_id/name,PART.get(name))
            silver[name]=stored.localCheckpoint(eager=True)
            modes.append({"dataset":name,"layer":"silver","mode":mode})
            target=metrics(silver[name],name)
            count_ok=(totals["rows"]==m["rows"]==acc["rows"]+rej["rows"]+dup["rows"] and target["rows"]==acc["rows"])
            unique_ok=silver[name].select(KEY[name]).distinct().count()==target["rows"]
            money_ok=True
            for c in MONEY.get(name,[]):
                ok=totals[c]==acc[c]+rej[c]+dup[c] and target[c]==acc[c]
                money_ok=money_ok and ok
                financial.append({"dataset":name,"column":c,"source_parseable":totals[c],"accepted":acc[c],"rejected":rej[c],"duplicate":dup[c],"silver":target[c],"matches":ok})
            score.append({"dataset":name,"batch_id":args.batch_id,"total":m["rows"],"accepted":acc["rows"],"rejected":rej["rows"],"duplicate":dup["rows"],"late_update_proxy":late,"silver_rows":target["rows"],"count_reconciled":count_ok,"unique":unique_ok,"financial_reconciled":money_ok})
            print("QUALITY:",score[-1],flush=True)
        csv_report(report/"quality_scorecard.csv",score); csv_report(report/"financial_reconciliation.csv",financial)
        csv_report(report/"snapshot_modes.csv",modes)
        csv_report(report/"quality_reasons.csv",reasons)
        if preflight(source,args.allow_source_note)!=manifest: raise RuntimeError("Input changed during execution")
        critical=sum(r["rejected"] for r in score)
        reconciled=all(r["count_reconciled"] and r["unique"] and r["financial_reconciled"] for r in score)
        gate={"batch_id":args.batch_id,"critical_rejects":critical,"count_and_money_reconciled":reconciled,"status":"BLOCKED" if critical or not reconciled else "PASS"}
        if gate["status"]=="PASS":
            gold=gold_frames(silver)
            rec=gold["billing_reconciliation"]
            n=rec.count()
            bill=metrics(silver["billing"],"billing")
            gross=metrics(rec,"billing")
            paid=silver["payments"].filter(F.col("payment_status")=="SUCCESS").agg(F.coalesce(F.sum("payment_amount"),F.lit(0))).first()[0]
            rec_paid=rec.agg(F.coalesce(F.sum("successful_paid"),F.lit(0))).first()[0]
            if not equal_metrics(bill,gross) or n!=bill["rows"] or paid!=rec_paid:
                gate.update(status="BLOCKED",reason="Gold billing/payment reconciliation failed")
            else:
                gold_metrics=[]
                for name,frame in gold.items():
                    stored,mode=write_snapshot(spark,frame,root/"curated"/"gold"/args.batch_id/name)
                    # Verify actual Delta readback, including all values.
                    stored=stored.select(*frame.columns)
                    if stored.exceptAll(frame).limit(1).count() or frame.exceptAll(stored).limit(1).count():
                        raise RuntimeError(f"Gold readback mismatch: {name}")
                    gold_metrics.append({"dataset":name,"rows":stored.count(),"mode":mode})
                csv_report(report/"gold_tables.csv",gold_metrics)
                csv_report(report/"billing_status_summary.csv",[r.asDict() for r in rec.groupBy("reconciliation_status").agg(F.count("*").alias("bills"),F.sum("net_amount").alias("net_amount"),F.sum("successful_paid").alias("successful_paid"),F.sum("balance").alias("balance")).collect()])
                gate.update(gold_path=str(root/"curated"/"gold"/args.batch_id),net_revenue=str(bill["net_amount"]),successful_payments=str(paid))
                if args.performance: performance_demo(spark,silver,report)
                write_json(root/"_metadata"/"member3_published_gold.json",gate)
        write_json(report/"gold_gate.json",gate)
        print("GOLD GATE:",json.dumps(gate),flush=True)
        print("ORIGINAL INPUTS UNCHANGED",flush=True)
        return gate["status"]
    finally:
        spark.stop()

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input",default="data/raw")
    p.add_argument("--output-root",default="data/lakehouse_member3")
    p.add_argument("--reports",default="reports/member3")
    p.add_argument("--batch-id",required=True)
    p.add_argument("--expect",choices=["PASS","BLOCKED","SCHEMA_DRIFT"],default="PASS")
    p.add_argument("--allow-source-note",action="store_true")
    p.add_argument("--performance",action="store_true")
    args=p.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]+",args.batch_id): p.error("Invalid batch ID")
    report=Path(args.reports).resolve()/(args.batch_id+"_"+datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")); report.mkdir(parents=True)
    try:
        status=run(args,report)
    except Exception as exc:
        status="SCHEMA_DRIFT" if str(exc).startswith("SCHEMA_DRIFT") else "ERROR"
        write_json(report/"gold_gate.json",{"status":"BLOCKED","failure":status,"message":str(exc)})
        print(status,str(exc),flush=True)
        if status=="ERROR": traceback.print_exc()
    print("REPORTS:",report,flush=True)
    print("EXPECTED RESULT:",args.expect,"ACTUAL:",status,flush=True)
    return 0 if status==args.expect else 1

if __name__=="__main__":
    sys.exit(main())
