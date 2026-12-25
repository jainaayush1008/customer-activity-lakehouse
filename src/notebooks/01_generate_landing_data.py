# Databricks notebook source
# MAGIC %md
# MAGIC # 01 – Generate dummy SMS files into the landing Volume
# MAGIC Stands in for "upstream systems drop files / events to cloud storage".
# MAGIC Files land at `/Volumes/<catalog>/bronze/landing/<entity>/dt=YYYY-MM-DD/`.

# COMMAND ----------
import os
import sys
from datetime import date, datetime, timezone

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "data_generator")))
import generate_sms_data as gen  # noqa: E402

dbutils.widgets.text("catalog", "sms_dev")
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("days", "1")
dbutils.widgets.text("messages_per_day", "5000")

catalog = dbutils.widgets.get("catalog")
start = dbutils.widgets.get("start_date") or datetime.now(timezone.utc).date().isoformat()
days = int(dbutils.widgets.get("days") or 1)
per_day = int(dbutils.widgets.get("messages_per_day") or 5000)

landing = f"/Volumes/{catalog}/bronze/landing"
summary = gen.generate_range(landing, date.fromisoformat(start), days=days, messages_per_day=per_day)
print(summary)
