# Databricks notebook source
# MAGIC %md
# MAGIC # Gold layer — star schema, KPIs, ML features, serving tables

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("processing_date", "")
processing_date = dbutils.widgets.get("processing_date")

silver_detail = f"{CATALOG}.{SILVER_SCHEMA}.detail_all_sources"
if not spark.catalog.tableExists(silver_detail):
    silver_detail = f"{CATALOG}.{SILVER_SCHEMA}.rt_orders"

df = spark.table(silver_detail)

# --- Dimension: Date ---
date_dim = (
    df.select(F.to_date("event_ts").alias("date_key"))
    .distinct()
    .withColumn("year", F.year("date_key"))
    .withColumn("quarter", F.quarter("date_key"))
    .withColumn("month", F.month("date_key"))
    .withColumn("day_of_week", F.dayofweek("date_key"))
)
date_dim.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.dim_date")

# --- Dimension: Region ---
if "region_code" in df.columns:
    (
        df.select("region_code").distinct()
        .withColumn("region_name", F.col("region_code"))
        .write.format("delta").mode("overwrite")
        .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.dim_region")
    )

# --- Fact: Daily sales KPI ---
fact_cols = ["region_code", "channel", "category"] if "region_code" in df.columns else []
fact = (
    df.withColumn("date_key", F.to_date("event_ts"))
    .groupBy("date_key", *[c for c in fact_cols if c in df.columns])
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount").alias("total_revenue"),
        F.sum("quantity").alias("total_quantity") if "quantity" in df.columns else F.count("*").alias("total_quantity"),
        F.avg("score").alias("avg_customer_score") if "score" in df.columns else F.lit(0).alias("avg_customer_score"),
        F.countDistinct("tenant_id").alias("active_tenants") if "tenant_id" in df.columns else F.lit(0).alias("active_tenants"),
    )
)
fact.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.fact_daily_kpi")

# --- Gold: Realtime dashboard (10 tables summary) ---
rt_summaries = []
for tbl in REALTIME_TABLES:
    st = f"{CATALOG}.{SILVER_SCHEMA}.rt_{tbl}"
    if spark.catalog.tableExists(st):
        rt_summaries.append(
            spark.table(st)
            .agg(
                F.lit(tbl).alias("table_name"),
                F.count("*").alias("row_count"),
                F.sum("gross_revenue").alias("total_gross_revenue") if "gross_revenue" in spark.table(st).columns else F.sum("amount").alias("total_gross_revenue"),
                F.max("_silver_processed_ts").alias("last_processed"),
            )
        )

if rt_summaries:
    summary = rt_summaries[0]
    for s in rt_summaries[1:]:
        summary = summary.unionByName(s)
    summary.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.{GOLD_SCHEMA}.realtime_dashboard"
    )

# --- ML feature store snapshot ---
features = (
    df.select(
        "tenant_id",
        "region_code",
        "channel",
        "amount",
        "score",
        "session_minutes",
        "latency_ms",
        "is_premium",
    )
    .filter(F.col("tenant_id").isNotNull())
    .groupBy("tenant_id")
    .agg(
        F.avg("amount").alias("avg_amount"),
        F.stddev("amount").alias("std_amount"),
        F.sum("session_minutes").alias("total_session_minutes"),
        F.max("score").alias("max_score"),
    )
)
features.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.ml_tenant_features")

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{GOLD_SCHEMA}"))
