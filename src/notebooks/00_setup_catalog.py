# Databricks notebook source
# MAGIC %md
# MAGIC # 00 – Setup: schemas + landing volume
# MAGIC Idempotent. Creates the medallion schemas and the Unity Catalog **Volume** that acts as the raw landing zone.
# MAGIC
# MAGIC | Schema | Layer | Written by |
# MAGIC |---|---|---|
# MAGIC | `bronze` | raw, as-ingested + audit columns | Auto Loader (notebook 02) |
# MAGIC | `silver` | cleaned / typed / deduped (dbt staging + intermediate, seeds, snapshots) | dbt |
# MAGIC | `gold`   | business marts | dbt |

# COMMAND ----------
dbutils.widgets.text("catalog", "sms_dev")
catalog = dbutils.widgets.get("catalog")

# NOTE: creating a catalog needs CREATE CATALOG on the metastore (and a managed location if your
# metastore has no default storage root). If your org pre-provisions catalogs, this is a no-op.
spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.bronze.landing")
print(f"Ready: {catalog}.[bronze|silver|gold] and /Volumes/{catalog}/bronze/landing")
