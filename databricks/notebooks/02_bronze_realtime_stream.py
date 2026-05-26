# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze realtime — 10 tables, 10k rows, 20 columns (structured streaming)

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
from pyspark.sql import functions as F
from pyspark.sql.types import *

dbutils.widgets.text("tables", json.dumps(REALTIME_TABLES))
dbutils.widgets.text("bronze_path", "bronze/event_hub")
dbutils.widgets.text("checkpoint_path", "checkpoints/bronze/event_hub")
dbutils.widgets.text("row_target", "10000")
dbutils.widgets.text("column_count", "20")

tables = json.loads(dbutils.widgets.get("tables"))
seed_path = f"{PATHS['landing']}/realtime/batch_seed"
capture_path = f"{PATHS['landing']}/eventhub_capture"
checkpoint = f"{PATHS['checkpoints']}/event_hub_bronze"

# Batch bootstrap from generated parquet (10 tables x 10k x 20 cols)
for tbl in tables:
    path = f"{seed_path}/{tbl}.parquet"
    df = (
        spark.read.parquet(path)
        .withColumn("table_name", F.lit(tbl))
        .withColumn("_ingest_mode", F.lit("batch_seed"))
        .withColumn("_event_ts", F.col("event_ts").cast("timestamp"))
    )
    assert len(df.columns) >= int(dbutils.widgets.get("column_count")), f"{tbl}: expected 20+ cols"
    bronze_tbl = f"{CATALOG}.{BRONZE_SCHEMA}.rt_{tbl}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(bronze_tbl)
    )
    print(f"{tbl}: {df.count()} rows -> {bronze_tbl}")

# Structured streaming from NDJSON capture (simulates Event Hub)
stream_df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
    .load(capture_path)
    .withColumn("_ingest_mode", F.lit("stream"))
    .withColumn("_stream_ts", F.current_timestamp())
)

def foreach_batch_fn(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    tbl_col = "table_name" if "table_name" in batch_df.columns else F.lit("unknown")
    for tbl in tables:
        part = batch_df.filter(F.col("table_name") == tbl) if "table_name" in batch_df.columns else batch_df
        if part.head(1):
            (
                part.withColumn("table_name", F.lit(tbl))
                .write.format("delta")
                .mode("append")
                .saveAsTable(f"{CATALOG}.{BRONZE_SCHEMA}.rt_{tbl}")
            )

query = (
    stream_df.writeStream
    .foreachBatch(foreach_batch_fn)
    .option("checkpointLocation", checkpoint)
    .trigger(processingTime="30 seconds")
    .start()
)

# Process one micro-batch for ADF pipeline completion
import time
time.sleep(35)
query.stop()

summary = spark.sql(f"""
  SELECT table_name, count(*) AS rows
  FROM (
    SELECT 'customers' AS table_name FROM {CATALOG}.{BRONZE_SCHEMA}.rt_customers
    UNION ALL SELECT 'orders' FROM {CATALOG}.{BRONZE_SCHEMA}.rt_orders
  ) GROUP BY 1
""")
display(summary)
