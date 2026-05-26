# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — all sources: joins, pivots, windowing, UDFs, CDC merge

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

dbutils.widgets.text("processing_date", "")
dbutils.widgets.text("sources", ",".join(SOURCES))

processing_date = dbutils.widgets.get("processing_date")
sources = [s.strip() for s in dbutils.widgets.get("sources").split(",") if s.strip()]

# --- Union all batch bronze sources into unified silver staging ---
bronze_dfs = []
for src in sources:
    tbl = f"{CATALOG}.{BRONZE_SCHEMA}.{src}_raw"
    if spark.catalog.tableExists(tbl):
        bronze_dfs.append(
            spark.table(tbl)
            .withColumn("_unified_source", F.lit(src))
        )

if not bronze_dfs:
    dbutils.notebook.exit("No bronze tables found")

unified = bronze_dfs[0]
for d in bronze_dfs[1:]:
    unified = unified.unionByName(d, allowMissingColumns=True)

# Transformations catalog
# A. Filter & column prune
silver = unified.filter(
    (F.col("is_deleted") == False) if "is_deleted" in unified.columns else F.lit(True)
)

# B. Aggregations by region + channel
agg_exprs = [
    F.count("*").alias("record_count"),
    F.sum("amount").alias("total_amount"),
    F.avg("score").alias("avg_score"),
    F.max("event_ts").alias("max_event_ts"),
]
group_cols = [c for c in ["region_code", "channel", "_unified_source"] if c in silver.columns]
if group_cols:
    agg_by_region = silver.groupBy(*group_cols).agg(*[e for e in agg_exprs if True])
    agg_by_region.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.{SILVER_SCHEMA}.agg_by_region_channel"
    )

# C. Window — running total per tenant
if "tenant_id" in silver.columns and "amount" in silver.columns:
    w = Window.partitionBy("tenant_id").orderBy("event_ts").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    silver = silver.withColumn("running_amount", F.sum("amount").over(w))

# D. Pivot category metrics
if "category" in silver.columns and "amount" in silver.columns:
    pivot_df = (
        silver.groupBy("region_code")
        .pivot("category")
        .sum("amount")
        .fillna(0)
    )
    pivot_df.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.{SILVER_SCHEMA}.pivot_amount_by_category"
    )

# E. Join realtime orders + customers (if exist)
if spark.catalog.tableExists(f"{CATALOG}.{BRONZE_SCHEMA}.rt_orders") and spark.catalog.tableExists(
    f"{CATALOG}.{BRONZE_SCHEMA}.rt_customers"
):
    orders = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.rt_orders")
    customers = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.rt_customers")
    id_o = [c for c in orders.columns if c.endswith("_id")][0]
    id_c = [c for c in customers.columns if c.endswith("_id")][0]
    joined = orders.alias("o").join(
        customers.alias("c"),
        F.col(f"o.{id_o}") == F.col(f"c.{id_c}"),
        "left",
    )
    joined.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.{SILVER_SCHEMA}.orders_enriched"
    )

# F. MERGE (CDC upsert) into conformed entity
conformed = f"{CATALOG}.{SILVER_SCHEMA}.conformed_entities"
silver_deduped = silver.dropDuplicates(
    [c for c in silver.columns if c.endswith("_id")][:1] or ["_bronze_file"]
)

if spark.catalog.tableExists(conformed):
    dt = DeltaTable.forName(spark, conformed)
    pk = [c for c in silver_deduped.columns if c.endswith("_id")][0]
    (
        dt.alias("t")
        .merge(silver_deduped.alias("s"), f"t.{pk} = s.{pk}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    silver_deduped.write.format("delta").mode("overwrite").saveAsTable(conformed)

# G. Write full silver detail
(
    silver_deduped.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("_unified_source")
    .saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.detail_all_sources")
)

display(spark.sql(f"SELECT _unified_source, count(*) FROM {CATALOG}.{SILVER_SCHEMA}.detail_all_sources GROUP BY 1"))
