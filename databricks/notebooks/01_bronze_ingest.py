# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingest — unify 5 sources into Delta bronze tables

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("source_system", "azure_sql")
dbutils.widgets.text("bronze_path", "bronze/azure_sql")
dbutils.widgets.text("ingest_ts", "")

source_system = dbutils.widgets.get("source_system")
bronze_path = dbutils.widgets.get("bronze_path")
ingest_ts = dbutils.widgets.get("ingest_ts") or str(spark.sql("SELECT current_timestamp()").collect()[0][0])

from pyspark.sql import functions as F
from pyspark.sql.types import *

raw_path = f"{PATHS['bronze']}/{source_system}"
landing_glob = f"{PATHS['landing']}/**/*"

# Read all parquet/csv/json under bronze path for this source
df = (
    spark.read.format("parquet")
    .option("mergeSchema", "true")
    .load(f"{raw_path}/*/*/*")
    .withColumn("_source_system", F.lit(source_system))
    .withColumn("_bronze_ingest_ts", F.lit(ingest_ts).cast("timestamp"))
    .withColumn("_bronze_file", F.input_file_name())
    .withColumn("_bronze_year", F.year(F.col("_bronze_ingest_ts")))
    .withColumn("_bronze_month", F.month(F.col("_bronze_ingest_ts")))
)

target = f"{CATALOG}.{BRONZE_SCHEMA}.{source_system}_raw"
(
    df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .partitionBy("_source_system", "_bronze_year", "_bronze_month")
    .saveAsTable(target)
)

display(spark.sql(f"SELECT _source_system, count(*) AS rows FROM {target} GROUP BY 1"))
