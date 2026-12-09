# Databricks notebook source
from pyspark.sql import functions as F
dbutils.widgets.text("catalog","baggage_dev")
C = dbutils.widgets.get("catalog")
j = spark.table(f"{C}.silver.baggage_journey")

def save(df,name):
    df.write.format("delta").mode("overwrite").saveAsTable(f"{C}.gold.{name}")

def kpis(groups):
    out = j.groupBy(*groups).agg(
        F.count("*").alias("total_bags"),
        *[F.sum(F.when(F.col("baggage_status")==status,1).otherwise(0)).alias(name)
          for status,name in [("ON_TIME","on_time_bags"),("DELAYED","delayed_bags"),("MISSING_DELIVERY","missing_delivery_bags")]],
        F.sum(F.when(~F.col("journey_complete"),1).otherwise(0)).alias("incomplete_journeys"),
        F.avg("arrival_to_delivery_minutes").alias("avg_delivery_minutes"))
    return (out.withColumn("delay_rate",F.round(100.0*F.col("delayed_bags")/F.col("total_bags"),2))
            .withColumn("on_time_rate",F.round(100.0*F.col("on_time_bags")/F.col("total_bags"),2))
            .withColumn("delivery_success_rate",F.round(100.0*(F.col("on_time_bags")+F.col("delayed_bags"))/F.col("total_bags"),2)))

for groups,name in [(["service_date"],"daily_baggage_kpis"),(["service_date","destination_airport"],"airport_performance"),(["service_date","airline"],"airline_performance")]:
    save(kpis(groups),name)

e = spark.table(f"{C}.silver.scan_events").join(j.select("bag_id","service_date"),"bag_id")
pairs = ["CHECKED_IN:SECURITY_SCREENED","SECURITY_SCREENED:SORTED","SORTED:LOADED"]
checkpoint = (e.filter(F.concat_ws(":", "previous_event","event_type").isin(pairs))
              .groupBy("service_date","airport_code","previous_event","event_type")
              .agg(F.count("*").alias("total_transitions"),F.avg("minutes_since_previous").alias("avg_minutes"),
                   F.expr("percentile_approx(minutes_since_previous, 0.95)").alias("p95_minutes")))
save(checkpoint,"checkpoint_performance")
