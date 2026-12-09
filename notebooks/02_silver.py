# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
dbutils.widgets.text("catalog", "baggage_dev")
C = dbutils.widgets.get("catalog")
spark.conf.set("spark.sql.session.timeZone", "UTC")

def raw(name):
    return spark.table(f"{C}.bronze.{name}_raw")

def save(df, name):
    df.write.format("delta").mode("overwrite").saveAsTable(f"{C}.silver.{name}")

airports = raw("airports").withColumn("airport_code", F.upper(F.trim("airport_code")))
airports = airports.filter(F.col("airport_code").rlike("^[A-Z]{3}$")).dropDuplicates(["airport_code"])
keys = airports.select("airport_code")
flights = (raw("flights")
    .withColumn("departure_time", F.expr("try_cast(departure_time AS TIMESTAMP)"))
    .withColumn("arrival_time", F.expr("try_cast(arrival_time AS TIMESTAMP)"))
    .withColumn("service_date", F.expr("try_cast(service_date AS DATE)"))
    .filter("flight_id IS NOT NULL AND service_date IS NOT NULL AND arrival_time > departure_time AND origin_airport <> destination_airport")
    .dropDuplicates(["flight_id"])
    .join(keys.withColumnRenamed("airport_code", "origin_airport"), "origin_airport", "left_semi")
    .join(keys.withColumnRenamed("airport_code", "destination_airport"), "destination_airport", "left_semi"))
bags = (raw("baggage").withColumn("weight_kg", F.expr("try_cast(weight_kg AS DOUBLE)"))
        .withColumn("service_date", F.expr("try_cast(service_date AS DATE)"))
        .filter("bag_id IS NOT NULL AND weight_kg BETWEEN 1 AND 50 AND service_date IS NOT NULL")
        .dropDuplicates(["bag_id"])
        .join(flights.select("flight_id", "service_date"), ["flight_id", "service_date"], "left_semi"))
for df, name in [(airports,"airports"), (flights,"flights"), (bags,"baggage")]:
    save(df, name)
# COMMAND ----------
types = ["CHECKED_IN", "SECURITY_SCREENED", "SORTED", "LOADED", "DELIVERED"]
lookup = bags.select("bag_id","flight_id").join(
    flights.select("flight_id","origin_airport","destination_airport","departure_time","arrival_time"), "flight_id")
events = raw("scan_events")
for col in ["event_id", "bag_id", "airport_code", "event_type"]:
    events = events.withColumn(col, F.trim(col))
events = (events.withColumn("airport_code", F.upper("airport_code"))
          .withColumn("event_type", F.upper("event_type"))
          .withColumn("original_timestamp", F.col("event_timestamp"))
          .withColumn("event_timestamp", F.expr("try_cast(event_timestamp AS TIMESTAMP)"))
          .join(lookup, "bag_id", "left"))
expected_airport = F.when(F.col("event_type") == "DELIVERED", F.col("destination_airport")).otherwise(F.col("origin_airport"))
error = (F.when(F.col("_corrupt_record").isNotNull(), "MALFORMED_JSON")
         .when(F.col("_rescued_data").isNotNull(), "SCHEMA_MISMATCH")
         .when(F.col("event_id").isNull() | (F.col("event_id") == ""), "INVALID_EVENT_ID")
         .when(F.col("bag_id").isNull() | (F.col("bag_id") == ""), "MISSING_BAG_ID")
         .when(F.col("event_timestamp").isNull(), "INVALID_TIMESTAMP")
         .when(F.col("event_type").isNull() | ~F.col("event_type").isin(types), "INVALID_EVENT_TYPE")
         .when(F.col("flight_id").isNull(), "UNKNOWN_BAG_ID")
         .when(F.col("airport_code").isNull() | (F.col("airport_code") != expected_airport), "INCORRECT_AIRPORT")
         .when((F.col("event_type") == "DELIVERED") & (F.col("event_timestamp") < F.col("arrival_time")), "INVALID_DELIVERY_TIME")
         .when((F.col("event_type") != "DELIVERED") & (F.col("event_timestamp") > F.col("departure_time")), "INVALID_ORIGIN_TIME"))
events = events.withColumn("error_reason", error)
invalid = events.filter("error_reason IS NOT NULL")
rank = Window.partitionBy("event_id").orderBy("ingested_at","source_file","event_timestamp","bag_id","event_type","airport_code")
ranked = events.filter("error_reason IS NULL").withColumn("rn", F.row_number().over(rank))
duplicates = ranked.filter("rn > 1").drop("rn").withColumn("error_reason", F.lit("DUPLICATE_EVENT"))
quarantine = invalid.unionByName(duplicates)
quarantine.write.format("delta").mode("overwrite").saveAsTable(f"{C}.audit.quarantine_events")
clean = ranked.filter("rn = 1").drop("rn","error_reason")
w = Window.partitionBy("bag_id").orderBy("event_timestamp","event_id")
intervals = (clean.withColumn("previous_event", F.lag("event_type").over(w))
             .withColumn("previous_timestamp", F.lag("event_timestamp").over(w))
             .withColumn("minutes_since_previous", (F.unix_timestamp("event_timestamp")-F.unix_timestamp("previous_timestamp"))/60))
save(intervals, "scan_events")
# COMMAND ----------
summary = clean.groupBy("bag_id").agg(
    F.countDistinct("event_type").alias("checkpoint_count"),
    F.min(F.when(F.col("event_type")=="CHECKED_IN", F.col("event_timestamp"))).alias("checkin_time"),
    F.min(F.when(F.col("event_type")=="DELIVERED", F.col("event_timestamp"))).alias("delivery_time"))
journeys = (bags.select("bag_id","flight_id","weight_kg")
            .join(summary,"bag_id","left")
            .join(flights.select("flight_id","airline","origin_airport","destination_airport","arrival_time","departure_time","service_date"),"flight_id")
            .fillna(0, subset=["checkpoint_count"])
            .withColumn("arrival_to_delivery_minutes",(F.unix_timestamp("delivery_time")-F.unix_timestamp("arrival_time"))/60)
            .withColumn("handling_minutes",(F.unix_timestamp("delivery_time")-F.unix_timestamp("checkin_time"))/60)
            .withColumn("missing_checkpoints",5-F.col("checkpoint_count"))
            .withColumn("baggage_status",F.when(F.col("delivery_time").isNull(),"MISSING_DELIVERY").when(F.col("arrival_to_delivery_minutes")>30,"DELAYED").otherwise("ON_TIME"))
            .withColumn("journey_complete",F.col("checkpoint_count")==5))
save(journeys,"baggage_journey")
