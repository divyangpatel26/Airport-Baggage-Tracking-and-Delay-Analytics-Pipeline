# Databricks notebook source
from pyspark.sql import functions as F
dbutils.widgets.text("catalog", "baggage_dev")
C = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{C}/bronze/landing"
STATE = f"/Volumes/{C}/audit/pipeline_state"
spark.conf.set("spark.sql.session.timeZone", "UTC")
schemas = {
    "airports": "airport_code STRING, airport_name STRING, city STRING",
    "flights": "flight_id STRING, airline STRING, origin_airport STRING, destination_airport STRING, departure_time STRING, arrival_time STRING, service_date STRING",
    "baggage": "bag_id STRING, flight_id STRING, weight_kg STRING, service_date STRING"
}
for name, schema in schemas.items():
    df = (spark.read.schema(schema).option("header", True)
          .option("recursiveFileLookup", True).csv(f"{LANDING}/{name}/")
          .select("*", F.col("_metadata.file_path").alias("source_file"))
          .withColumn("ingested_at", F.current_timestamp()))
    df.write.format("delta").mode("overwrite").saveAsTable(f"{C}.bronze.{name}_raw")
# COMMAND ----------
schema = "event_id STRING, bag_id STRING, airport_code STRING, event_type STRING, event_timestamp STRING, _rescued_data STRING, _corrupt_record STRING"
scans = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", "json")
         .option("cloudFiles.schemaLocation", f"{STATE}/events_schema")
         .option("cloudFiles.schemaEvolutionMode", "rescue")
         .option("rescuedDataColumn", "_rescued_data")
         .option("columnNameOfCorruptRecord", "_corrupt_record")
         .schema(schema).load(f"{LANDING}/scan_events/")
         .select("*", F.col("_metadata.file_path").alias("source_file"))
         .withColumn("ingested_at", F.current_timestamp()))
query = (scans.writeStream.format("delta").outputMode("append")
         .option("checkpointLocation", f"{STATE}/events_checkpoint")
         .trigger(availableNow=True).toTable(f"{C}.bronze.scan_events_raw"))
query.awaitTermination()
