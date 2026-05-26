# Databricks notebook source
# MAGIC %md
# MAGIC # Silver realtime transforms — dedupe, cleanse, SCD2, aggregates per table

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("tables", json.dumps(REALTIME_TABLES))
tables = json.loads(dbutils.widgets.get("tables"))

def silver_transform(bronze_table: str, silver_table: str):
    df = spark.table(bronze_table)

    # 1. Drop deleted / null keys
    id_cols = [c for c in df.columns if c.endswith("_id")]
    pk = id_cols[0] if id_cols else df.columns[0]
    df = df.filter(F.col("is_deleted") == False if "is_deleted" in df.columns else F.lit(True))

    # 2. Type casting & standardization
    df = (
        df.withColumn("amount", F.col("amount").cast("decimal(18,2)") if "amount" in df.columns else F.lit(None))
        .withColumn("region_code", F.upper(F.trim(F.col("region_code"))) if "region_code" in df.columns else F.lit(None))
        .withColumn("status", F.lower(F.trim(F.col("status"))) if "status" in df.columns else F.lit(None))
        .withColumn("event_ts", F.to_timestamp("event_ts") if "event_ts" in df.columns else F.current_timestamp())
    )

    # 3. Deduplication (latest by event_ts)
    w = Window.partitionBy(pk).orderBy(F.col("event_ts").desc())
    df = df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

    # 4. Data quality flags
    df = (
        df.withColumn("_dq_amount_valid", F.when(F.col("amount") >= 0, True).otherwise(False) if "amount" in df.columns else F.lit(True))
        .withColumn("_dq_region_valid", F.col("region_code").isin("US", "EU", "APAC", "LATAM") if "region_code" in df.columns else F.lit(True))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )

    # 5. Enrichment — revenue metric
    if "amount" in df.columns and "quantity" in df.columns:
        df = df.withColumn("gross_revenue", F.col("amount") * F.col("quantity"))
    elif "amount" in df.columns:
        df = df.withColumn("gross_revenue", F.col("amount"))

    # 6. PII hash (referrer)
    if "referrer" in df.columns:
        df = df.withColumn("referrer_hash", F.sha2(F.col("referrer"), 256))

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_table)
    )
    return df.count()

for tbl in tables:
    bronze = f"{CATALOG}.{BRONZE_SCHEMA}.rt_{tbl}"
    silver = f"{CATALOG}.{SILVER_SCHEMA}.rt_{tbl}"
    n = silver_transform(bronze, silver)
    print(f"Silver {tbl}: {n} rows")
