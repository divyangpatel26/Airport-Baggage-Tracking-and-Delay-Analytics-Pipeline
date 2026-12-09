# Databricks notebook source
# Run manually after creating an external location with IAM.
dbutils.widgets.text("catalog", "baggage_dev")
dbutils.widgets.text("landing_s3", "")
catalog = dbutils.widgets.get("catalog")
landing = dbutils.widgets.get("landing_s3").rstrip("/") + "/"
import re
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog)
assert re.fullmatch(r"s3://[a-z0-9-]+/landing/", landing), "Enter your S3 landing path"
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
for schema in ("bronze", "silver", "gold", "audit"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.bronze.landing LOCATION '{landing}'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.audit.pipeline_state")
display(dbutils.fs.ls(f"/Volumes/{catalog}/bronze/landing"))
