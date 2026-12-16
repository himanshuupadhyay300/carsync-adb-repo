# Databricks notebook source
dbutils.widgets.text("landing_timestamp", "", "Landing Timestamp")
dbutils.widgets.text("table_name", "", "Table Name")

landing_timestamp = dbutils.widgets.get("landing_timestamp")
table_name = dbutils.widgets.get("table_name")

# COMMAND ----------

bronze_df = spark.read.table(f"adb_caresync.bronze." + table_name).filter(f"landing_timestamp = '{landing_timestamp}'")

# COMMAND ----------

from pyspark.sql import functions as F 
updated_df = bronze_df.withColumn("insert_timestamp", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())

# COMMAND ----------

updated_df.write.mode("overwrite").saveAsTable("adb_caresync.silver." + table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from adb_caresync.silver.hospitals

# COMMAND ----------

record_count = updated_df.count()
dbutils.notebook.exit(str(record_count))
