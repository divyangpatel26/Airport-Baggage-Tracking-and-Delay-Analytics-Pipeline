# Databricks notebook source
from pyspark.sql import functions as F
import uuid
dbutils.widgets.text("catalog","baggage_dev")
C = dbutils.widgets.get("catalog")
expected = spark.table(f"{C}.silver.baggage_journey").count()
rows = []
for name in ["daily_baggage_kpis","airport_performance","airline_performance"]:
    df = spark.table(f"{C}.gold.{name}")
    actual = df.agg(F.sum("total_bags")).first()[0] or 0
    invalid = df.filter("total_bags <> on_time_bags + delayed_bags + missing_delivery_bags").count()
    rows.extend([(name+"_count",float(actual),float(expected),"CRITICAL",actual==expected),
                 (name+"_statuses",float(invalid),0.0,"CRITICAL",invalid==0)])
report = (spark.createDataFrame(rows,"check_name STRING, actual DOUBLE, expected DOUBLE, severity STRING, passed BOOLEAN")
          .withColumn("run_id",F.lit(str(uuid.uuid4()))).withColumn("stage",F.lit("gold"))
          .withColumn("checked_at",F.current_timestamp()))
report.write.format("delta").mode("append").saveAsTable(f"{C}.audit.data_quality_results")
display(report)
if any(not r[4] for r in rows):
    raise RuntimeError("Gold quality gate failed")
