# Databricks notebook source
# MAGIC %md
# MAGIC # 02 – Bronze ingestion with Auto Loader
# MAGIC * Incremental & exactly-once per file (checkpoint tracks processed files).
# MAGIC * **Everything lands as STRING** (`inferColumnTypes=false`) – bronze never fails on bad types; dbt staging casts.
# MAGIC * Adds audit columns `_source_file`, `_ingested_at`. Unexpected fields go to `_rescued_data`.
# MAGIC * `trigger(availableNow=True)` = batch-style incremental run, ideal for scheduled Jobs.

# COMMAND ----------
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "sms_dev")
catalog = dbutils.widgets.get("catalog")
base = f"/Volumes/{catalog}/bronze/landing"

ENTITIES = {
    # landing folder      : (file format, bronze table)
    "accounts":        ("csv",  "raw_sms_accounts"),
    "campaigns":       ("csv",  "raw_sms_campaigns"),
    "sms_messages":    ("json", "raw_sms_messages"),
    "delivery_events": ("json", "raw_sms_delivery_events"),
}

# COMMAND ----------
def ingest(entity: str, fmt: str, table: str) -> None:
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", f"{base}/_schemas/{entity}")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
    )
    if fmt == "csv":
        reader = reader.option("header", "true")

    df = reader.load(f"{base}/{entity}/").select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )
    (
        df.writeStream.option("checkpointLocation", f"{base}/_checkpoints/{entity}")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"`{catalog}`.bronze.{table}")
        .awaitTermination()
    )


for entity, (fmt, table) in ENTITIES.items():
    ingest(entity, fmt, table)
    print(f"{table}: {spark.table(f'`{catalog}`.bronze.{table}').count():,} rows")
