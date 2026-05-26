# Databricks notebook source
# MAGIC %md
# MAGIC # Medallion config — storage paths, Unity Catalog, source registry

# COMMAND ----------

dbutils.widgets.text("storage_account", "stdataflowmedallion")
dbutils.widgets.text("catalog", "medallion_catalog")
dbutils.widgets.text("schema_bronze", "bronze")
dbutils.widgets.text("schema_silver", "silver")
dbutils.widgets.text("schema_gold", "gold")

STORAGE = dbutils.widgets.get("storage_account")
CATALOG = dbutils.widgets.get("catalog")
BRONZE_SCHEMA = dbutils.widgets.get("schema_bronze")
SILVER_SCHEMA = dbutils.widgets.get("schema_silver")
GOLD_SCHEMA = dbutils.widgets.get("schema_gold")

BASE = f"abfss://medallion@{STORAGE}.dfs.core.windows.net"

PATHS = {
    "landing": f"{BASE}/landing",
    "bronze": f"{BASE}/bronze",
    "silver": f"{BASE}/silver",
    "gold": f"{BASE}/gold",
    "checkpoints": f"{BASE}/checkpoints",
}

SOURCES = ["azure_sql", "blob_storage", "rest_api", "cosmos_db", "event_hub"]

REALTIME_TABLES = [
    "customers", "orders", "order_items", "products", "inventory",
    "payments", "shipments", "returns", "reviews", "sessions",
]

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for s in [BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{s}")

print("Paths:", PATHS)
print("Sources:", SOURCES)
