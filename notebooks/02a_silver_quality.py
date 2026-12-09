# Databricks notebook source
from pyspark.sql import functions as F
import uuid
dbutils.widgets.text("catalog","baggage_dev")
C = dbutils.widgets.get("catalog")
raw = spark.table(f"{C}.bronze.scan_events_raw")
clean = spark.table(f"{C}.silver.scan_events")
bad = spark.table(f"{C}.audit.quarantine_events")
bags = spark.table(f"{C}.silver.baggage")
j = spark.table(f"{C}.silver.baggage_journey")
flights = spark.table(f"{C}.silver.flights")
n, good, rejected, b = raw.count(), clean.count(), bad.count(), bags.count()
checks = [
    ("source_nonempty", n, 1, "CRITICAL", n > 0),
    ("scan_reconciliation",good+rejected,n,"CRITICAL",good+rejected==n),
    ("unique_events",clean.select("event_id").distinct().count(),good,"CRITICAL",clean.select("event_id").distinct().count()==good),
    ("required_fields",clean.filter("event_id IS NULL OR bag_id IS NULL OR event_timestamp IS NULL").count(),0,"CRITICAL",None),
    ("journey_count",j.count(),b,"CRITICAL",None),
    ("unique_bags",j.select("bag_id").distinct().count(),b,"CRITICAL",None),
    ("orphan_bags",bags.join(flights.select("flight_id"),"flight_id","left_anti").count(),0,"CRITICAL",None),
    ("negative_delivery",j.filter("arrival_to_delivery_minutes < 0").count(),0,"CRITICAL",None),
    ("quarantine_pct",100*rejected/max(n,1),5,"WARNING",100*rejected/max(n,1)<=5),
    ("missing_delivery_pct",100*j.filter("baggage_status = 'MISSING_DELIVERY'").count()/max(b,1),5,"WARNING",None),
]
rows = [(name,float(actual),float(expected),severity,
         bool(passed if passed is not None else (actual<=expected if severity=="WARNING" else actual==expected)))
        for name,actual,expected,severity,passed in checks]
report = (spark.createDataFrame(rows,"check_name STRING, actual DOUBLE, expected DOUBLE, severity STRING, passed BOOLEAN")
          .withColumn("run_id",F.lit(str(uuid.uuid4()))).withColumn("stage",F.lit("silver"))
          .withColumn("checked_at",F.current_timestamp()))
report.write.format("delta").mode("append").saveAsTable(f"{C}.audit.data_quality_results")
display(report)
if any(not r[4] and r[3]=="CRITICAL" for r in rows):
    raise RuntimeError("Silver quality gate failed")
