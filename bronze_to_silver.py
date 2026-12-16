# Databricks notebook source
# ------------------------------------------------------------------
# Parameters (passed in by the orchestrating job)
#   landing_timestamp : bronze batch to process
#   table_name        : bronze/silver table name
#   merge_keys        : comma-separated key columns (required for MERGE)
#   load_type         : FULL | APPEND | MERGE
# ------------------------------------------------------------------
dbutils.widgets.text("landing_timestamp", "", "Landing Timestamp")
dbutils.widgets.text("table_name", "", "Table Name")
dbutils.widgets.text("merge_keys", "", "Merge Keys")
dbutils.widgets.text("load_type", "", "Load Type")

# Read widget values into Python variables
landing_timestamp = dbutils.widgets.get("landing_timestamp")
table_name = dbutils.widgets.get("table_name")
merge_keys = dbutils.widgets.get("merge_keys")
load_type = dbutils.widgets.get("load_type")

# COMMAND ----------

# Read only the current batch from the bronze table, filtered by landing_timestamp
bronze_df = spark.read.table(f"adb_caresync.bronze." + table_name).filter(f"landing_timestamp = '{landing_timestamp}'")

# COMMAND ----------

# Add audit columns: insert_timestamp (when the row was first loaded) and updated_at (last change)
from pyspark.sql import functions as F 
updated_df = bronze_df.withColumn("insert_timestamp", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())

# COMMAND ----------

# ------------------------------------------------------------------
# Load setup & validation
# - Build the silver target table name
# - Normalise load_type (case/whitespace insensitive)
# - Fail fast on an unsupported load_type or missing merge keys
# ------------------------------------------------------------------
from delta.tables import DeltaTable

target_table = "adb_caresync.silver." + table_name
load_type_norm = load_type.strip().upper()

SUPPORTED_LOAD_TYPES = {"FULL", "APPEND", "MERGE"}
if load_type_norm not in SUPPORTED_LOAD_TYPES:
    raise ValueError(f"Unsupported load_type '{load_type}'. Expected FULL, APPEND or MERGE.")

# Parse merge keys into a clean list, e.g. "id, code" -> ["id", "code"]
keys = [k.strip() for k in merge_keys.split(",") if k.strip()]
if load_type_norm == "MERGE" and not keys:
    raise ValueError("merge_keys must be provided (comma-separated) when load_type = 'MERGE'")

print(f"Target: {target_table} | Load type: {load_type_norm} | Merge keys: {keys}")

# COMMAND ----------

# DBTITLE 1,FULL load - overwrite target
# ------------------------------------------------------------------
# FULL load
# Replace the entire silver table with the current batch.
# Runs only when load_type = 'FULL'.
# ------------------------------------------------------------------
if load_type_norm == "FULL":
    updated_df.write.mode("overwrite").saveAsTable(target_table)
    print(f"FULL load complete: {target_table} overwritten")

# COMMAND ----------

# DBTITLE 1,APPEND load - add batch to target
# ------------------------------------------------------------------
# APPEND load
# Add the current batch to the silver table as-is (no updates, no dedup
# against existing rows). Creates the table if it does not exist yet.
# Runs only when load_type = 'APPEND'.
# ------------------------------------------------------------------
if load_type_norm == "APPEND":
    updated_df.write.mode("append").saveAsTable(target_table)
    print(f"APPEND load complete: batch appended to {target_table}")

# COMMAND ----------

# DBTITLE 1,MERGE load - upsert on merge keys
# ------------------------------------------------------------------
# MERGE load (upsert)
# - Matched on merge keys     -> update the existing record
# - Not matched on merge keys -> insert as a new record
# Runs only when load_type = 'MERGE'.
# ------------------------------------------------------------------
if load_type_norm == "MERGE":
    # Keep one row per key in the source batch; duplicate keys would cause
    # a "multiple source rows matched" merge error
    source_df = updated_df.dropDuplicates(keys)

    if not spark.catalog.tableExists(target_table):
        # First run: target does not exist yet, so create it from the batch
        source_df.write.mode("overwrite").saveAsTable(target_table)
        print(f"MERGE: {target_table} did not exist, created from batch")
    else:
        # Join condition on all merge keys, e.g. t.`id` = s.`id` AND t.`code` = s.`code`
        merge_condition = " AND ".join([f"t.`{k}` = s.`{k}`" for k in keys])

        # On update, overwrite every column except insert_timestamp so the
        # original load time of the record is preserved
        update_set = {f"`{c}`": f"s.`{c}`" for c in source_df.columns if c != "insert_timestamp"}

        (DeltaTable.forName(spark, target_table).alias("t")
            .merge(source_df.alias("s"), merge_condition)
            .whenMatchedUpdate(set=update_set)   # existing records -> update
            .whenNotMatchedInsertAll()           # new records      -> insert
            .execute())
        print(f"MERGE load complete: {target_table} upserted on keys {keys}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Ad-hoc check of a silver table after the load
# MAGIC select * from adb_caresync.silver.hospitals

# COMMAND ----------

# Return the number of records processed in this batch to the calling job
record_count = updated_df.count()
dbutils.notebook.exit(str(record_count))

# COMMAND ----------

# Drop duplicate records from the DataFrame
updated_df = updated_df.dropDuplicates()
