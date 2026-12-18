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

print("=" * 60)
print("[STEP 1] Reading job parameters")
print(f"  landing_timestamp = '{landing_timestamp}'")
print(f"  table_name        = '{table_name}'")
print(f"  merge_keys        = '{merge_keys}'")
print(f"  load_type         = '{load_type}'")
print("=" * 60)

# COMMAND ----------

# Read only the current batch from the bronze table, filtered by landing_timestamp
bronze_table = f"adb_caresync.bronze." + table_name
filter_condition = f"landing_timestamp = '{landing_timestamp}'"

print("[STEP 2] Reading data from bronze")
print(f"  Source table : {bronze_table}")
print(f"  Filter       : {filter_condition}")
print(f"  Equivalent query:\n    SELECT * FROM {bronze_table} WHERE {filter_condition}")

bronze_df = spark.read.table(bronze_table).filter(filter_condition)

bronze_count = bronze_df.count()
print(f"  Rows read from bronze for this landing: {bronze_count}")
if bronze_count == 0:
    print("  WARNING: no rows matched this landing_timestamp - check the parameter value!")

# COMMAND ----------

# Add audit columns: insert_timestamp (when the row was first loaded) and updated_at (last change)
from pyspark.sql import functions as F 
print("[STEP 3] Applying transformations")
print("  Setting insert_timestamp = current_timestamp()")
print("  Setting updated_at       = current_timestamp()")

updated_df = bronze_df.withColumn("insert_timestamp", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())

print(f"  Equivalent query:\n    SELECT * EXCEPT (insert_timestamp, updated_at), current_timestamp() AS insert_timestamp, current_timestamp() AS updated_at\n    FROM {bronze_table} WHERE {filter_condition}")
print(f"  Output columns: {updated_df.columns}")

# COMMAND ----------

# ------------------------------------------------------------------
# Load setup & validation
# - Build the silver target table name
# - Normalise load_type (case/whitespace insensitive)
# - Fail fast on an unsupported load_type or missing merge keys
# ------------------------------------------------------------------
from delta.tables import DeltaTable

print("[STEP 4] Validating load settings")

target_table = "adb_caresync.silver." + table_name
load_type_norm = str(load_type).strip().upper() if load_type else 'FULL'

SUPPORTED_LOAD_TYPES = {"FULL", "APPEND", "MERGE"}
if load_type_norm not in SUPPORTED_LOAD_TYPES:
    raise ValueError(f"Unsupported load_type '{load_type}'. Expected FULL, APPEND or MERGE.")

# Parse merge keys into a clean list, e.g. "id, code" -> ["id", "code"]
keys = [k.strip() for k in merge_keys.split(",") if k.strip()]
if load_type_norm == "MERGE" and not keys:
    raise ValueError("merge_keys must be provided (comma-separated) when load_type = 'MERGE'")

print(f"  Target table     : {target_table}")
print(f"  Load type        : {load_type_norm}")
print(f"  Merge keys       : {keys}")
print(f"  Target exists?   : {spark.catalog.tableExists(target_table)}")
print("  Validation passed")

# COMMAND ----------

# DBTITLE 1,FULL load - overwrite target
# ------------------------------------------------------------------
# FULL load
# Replace the entire silver table with the current batch.
# Runs only when load_type = 'FULL'.
# ------------------------------------------------------------------
if load_type_norm == "FULL":
    print("[STEP 5] FULL load")
    print(f"  Equivalent query:\n    CREATE OR REPLACE TABLE {target_table} AS\n    SELECT * FROM <transformed batch from STEP 3>")
    updated_df.write.mode("overwrite").saveAsTable(target_table)
    print(f"FULL load complete: {target_table} overwritten")
    print(f"  Rows now in {target_table}: {spark.read.table(target_table).count()}")
else:
    print(f"[STEP 5] FULL load skipped (load_type = {load_type_norm})")

# COMMAND ----------

# DBTITLE 1,APPEND load - add batch to target
# ------------------------------------------------------------------
# APPEND load
# Add the current batch to the silver table as-is (no updates, no dedup
# against existing rows). Creates the table if it does not exist yet.
# Runs only when load_type = 'APPEND'.
# ------------------------------------------------------------------
if load_type_norm == "APPEND":
    print("[STEP 6] APPEND load")
    print(f"  Equivalent query:\n    INSERT INTO {target_table}\n    SELECT * FROM <transformed batch from STEP 3>")
    updated_df.write.mode("append").saveAsTable(target_table)
    print(f"APPEND load complete: batch appended to {target_table}")
    print(f"  Rows now in {target_table}: {spark.read.table(target_table).count()}")
else:
    print(f"[STEP 6] APPEND load skipped (load_type = {load_type_norm})")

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
    print("[STEP 7] MERGE load")
    source_df = updated_df.dropDuplicates(keys)
    source_count = source_df.count()
    print(f"  Source rows after dropDuplicates({keys}): {source_count} (removed {updated_df.count() - source_count} duplicate-key rows)")

    if not spark.catalog.tableExists(target_table):
        # First run: target does not exist yet, so create it from the batch
        print(f"  Equivalent query:\n    CREATE TABLE {target_table} AS\n    SELECT * FROM <deduplicated batch>")
        source_df.write.mode("overwrite").saveAsTable(target_table)
        print(f"MERGE: {target_table} did not exist, created from batch")
    else:
        # Join condition on all merge keys, e.g. t.`id` = s.`id` AND t.`code` = s.`code`
        merge_condition = " AND ".join([f"t.`{k}` = s.`{k}`" for k in keys])

        # On update, overwrite every column except insert_timestamp so the
        # original load time of the record is preserved
        update_set = {f"`{c}`": f"s.`{c}`" for c in source_df.columns if c != "insert_timestamp"}

        set_clause = ",\n        ".join([f"t.{k} = {v}" for k, v in update_set.items()])
        merge_sql = (
            f"MERGE INTO {target_table} AS t\n"
            f"    USING <deduplicated batch> AS s\n"
            f"    ON {merge_condition}\n"
            f"    WHEN MATCHED THEN UPDATE SET\n        {set_clause}\n"
            f"    WHEN NOT MATCHED THEN INSERT *"
        )
        print(f"  Merge condition : {merge_condition}")
        print(f"  Equivalent query:\n    {merge_sql}")

        (DeltaTable.forName(spark, target_table).alias("t")
            .merge(source_df.alias("s"), merge_condition)
            .whenMatchedUpdate(set=update_set)   # existing records -> update
            .whenNotMatchedInsertAll()           # new records      -> insert
            .execute())
        print(f"MERGE load complete: {target_table} upserted on keys {keys}")

        # Show what the merge did (inserted / updated rows) from the Delta history
        metrics = spark.sql(f"DESCRIBE HISTORY {target_table} LIMIT 1").select("operationMetrics").first()[0]
        print(f"  Rows inserted: {metrics.get('numTargetRowsInserted')} | Rows updated: {metrics.get('numTargetRowsUpdated')}")
    print(f"  Rows now in {target_table}: {spark.read.table(target_table).count()}")
else:
    print(f"[STEP 7] MERGE load skipped (load_type = {load_type_norm})")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Ad-hoc check of a silver table after the load
# MAGIC select * from adb_caresync.silver.hospitals

# COMMAND ----------

# Return the number of records processed in this batch to the calling job
record_count = updated_df.count()

print("[STEP 8] Finishing notebook")
print(f"  Returning record_count = {record_count} to the caller")
print("=" * 60)

dbutils.notebook.exit(str(record_count))

# COMMAND ----------

# Drop duplicate records from the DataFrame
updated_df = updated_df.dropDuplicates()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM silver.hospitals;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) FROM silver.doctors;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) FROM silver.patients;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT patient_id) AS unique_patients
# MAGIC FROM silver.patients;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM silver.patients
# MAGIC WHERE first_name = 'Oliver'
# MAGIC   AND last_name = 'Hayes';
