"""
Generate sample data for 5 ADF sources + 10 realtime tables (10k rows x 20 cols each).
Run: python scripts/generate_sample_data.py --output data/landing
"""

from __future__ import annotations

import argparse
import json
import random
import string
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd

ROW_COUNT = 10_000
COLUMN_COUNT = 20
TABLE_COUNT = 10
SEED = 42

TABLE_NAMES = [
    "customers",
    "orders",
    "order_items",
    "products",
    "inventory",
    "payments",
    "shipments",
    "returns",
    "reviews",
    "sessions",
]

SOURCE_SQL_TABLES = ["dim_customer", "fact_sales", "dim_product"]
SOURCE_BLOB_FILES = ["transactions.csv", "web_events.json", "marketing_leads.parquet"]
SOURCE_REST_ENTITIES = ["users", "campaigns", "metrics"]
SOURCE_COSMOS_COLLECTIONS = ["carts", "wishlists", "notifications"]


def _rand_str(n: int = 12) -> str:
    return "".join(random.choices(string.ascii_lowercase, k=n))


def _base_columns(prefix: str) -> dict:
    """20 columns per table: ids, dims, metrics, flags, timestamps."""
    return {
        f"{prefix}_id": [str(uuid.uuid4()) for _ in range(ROW_COUNT)],
        "tenant_id": [random.randint(1, 50) for _ in range(ROW_COUNT)],
        "region_code": [random.choice(["US", "EU", "APAC", "LATAM"]) for _ in range(ROW_COUNT)],
        "category": [random.choice(["A", "B", "C", "D"]) for _ in range(ROW_COUNT)],
        "status": [random.choice(["active", "pending", "closed", "cancelled"]) for _ in range(ROW_COUNT)],
        "amount": [round(random.uniform(1.0, 9999.99), 2) for _ in range(ROW_COUNT)],
        "quantity": [random.randint(1, 500) for _ in range(ROW_COUNT)],
        "discount_pct": [round(random.uniform(0, 0.5), 3) for _ in range(ROW_COUNT)],
        "tax_amount": [round(random.uniform(0, 200), 2) for _ in range(ROW_COUNT)],
        "score": [round(random.uniform(0, 100), 2) for _ in range(ROW_COUNT)],
        "is_premium": [random.choice([True, False]) for _ in range(ROW_COUNT)],
        "is_deleted": [False] * (ROW_COUNT - 50) + [True] * 50,
        "channel": [random.choice(["web", "mobile", "store", "api"]) for _ in range(ROW_COUNT)],
        "device_type": [random.choice(["ios", "android", "desktop", "tablet"]) for _ in range(ROW_COUNT)],
        "referrer": [_rand_str(8) for _ in range(ROW_COUNT)],
        "campaign_id": [f"cmp_{random.randint(1000, 9999)}" for _ in range(ROW_COUNT)],
        "session_minutes": [random.randint(0, 180) for _ in range(ROW_COUNT)],
        "latency_ms": [random.randint(10, 5000) for _ in range(ROW_COUNT)],
        "event_ts": [
            (datetime.now(UTC) - timedelta(seconds=random.randint(0, 86400 * 30))).isoformat().replace("+00:00", "Z")
            for _ in range(ROW_COUNT)
        ],
        "ingest_ts": [datetime.now(UTC).isoformat().replace("+00:00", "Z")] * ROW_COUNT,
    }


def generate_realtime_tables(output_dir: Path) -> None:
    """10 tables x 10k rows x 20 columns for Event Hub / streaming bronze."""
    rt_dir = output_dir / "realtime" / "batch_seed"
    rt_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"tables": [], "row_count": ROW_COUNT, "column_count": COLUMN_COUNT}

    for name in TABLE_NAMES:
        df = pd.DataFrame(_base_columns(name.rstrip("s")))
        # Ensure exactly 20 columns
        assert len(df.columns) == COLUMN_COUNT, f"{name}: {len(df.columns)} cols"
        parquet_path = rt_dir / f"{name}.parquet"
        df.to_parquet(parquet_path, index=False)
        manifest["tables"].append({"name": name, "path": str(parquet_path), "rows": len(df)})

    (rt_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(f"Realtime seed: {TABLE_COUNT} tables, {ROW_COUNT} rows each -> {rt_dir}")


def generate_blob_sources(output_dir: Path) -> None:
    blob_dir = output_dir / "blob"
    blob_dir.mkdir(parents=True, exist_ok=True)

    # CSV
    df_csv = pd.DataFrame(_base_columns("txn"))
    df_csv.to_csv(blob_dir / "transactions.csv", index=False)

    # JSON (array of records)
    df_json = pd.DataFrame(_base_columns("evt"))
    records = df_json.head(5000).to_dict(orient="records")
    (blob_dir / "web_events.json").write_text(json.dumps(records, indent=None))

    # Parquet
    df_pq = pd.DataFrame(_base_columns("lead"))
    df_pq.to_parquet(blob_dir / "marketing_leads.parquet", index=False)

    print(f"Blob sources -> {blob_dir}")


def generate_rest_api_mock(output_dir: Path) -> None:
    api_dir = output_dir / "rest_api"
    api_dir.mkdir(parents=True, exist_ok=True)
    for entity in SOURCE_REST_ENTITIES:
        df = pd.DataFrame(_base_columns(entity[:3]))
        payload = {"entity": entity, "count": len(df), "data": df.head(2000).to_dict(orient="records")}
        (api_dir / f"{entity}.json").write_text(json.dumps(payload))
    print(f"REST mock -> {api_dir}")


def generate_cosmos_json(output_dir: Path) -> None:
    cosmos_dir = output_dir / "cosmos"
    cosmos_dir.mkdir(parents=True, exist_ok=True)
    for coll in SOURCE_COSMOS_COLLECTIONS:
        df = pd.DataFrame(_base_columns(coll[:3]))
        df["id"] = [str(uuid.uuid4()) for _ in range(len(df))]
        df["_ts"] = int(datetime.now(UTC).timestamp())
        (cosmos_dir / f"{coll}.json").write_text(df.head(3000).to_json(orient="records"))
    print(f"Cosmos mock -> {cosmos_dir}")


def generate_sql_scripts(output_dir: Path) -> None:
    sql_dir = output_dir / "sql"
    sql_dir.mkdir(parents=True, exist_ok=True)
    for tbl in SOURCE_SQL_TABLES:
        df = pd.DataFrame(_base_columns(tbl[:3]))
        # Export as INSERT-friendly CSV for bulk load simulation
        df.to_csv(sql_dir / f"{tbl}.csv", index=False)
        ddl = f"""
CREATE TABLE dbo.{tbl} (
    {tbl}_id UNIQUEIDENTIFIER PRIMARY KEY,
    tenant_id INT,
    region_code NVARCHAR(10),
    category NVARCHAR(5),
    status NVARCHAR(20),
    amount DECIMAL(18,2),
    quantity INT,
    discount_pct DECIMAL(5,3),
    tax_amount DECIMAL(18,2),
    score DECIMAL(5,2),
    is_premium BIT,
    is_deleted BIT,
    channel NVARCHAR(20),
    device_type NVARCHAR(20),
    referrer NVARCHAR(50),
    campaign_id NVARCHAR(20),
    session_minutes INT,
    latency_ms INT,
    event_ts DATETIME2,
    ingest_ts DATETIME2
);
"""
        (sql_dir / f"{tbl}.ddl.sql").write_text(ddl.strip())
    print(f"SQL sources -> {sql_dir}")


def generate_event_hub_ndjson(output_dir: Path) -> None:
    """NDJSON files simulating Event Hub capture for ADF Copy / Databricks Autoloader."""
    eh_dir = output_dir / "eventhub_capture"
    eh_dir.mkdir(parents=True, exist_ok=True)
    for name in TABLE_NAMES[:5]:
        df = pd.DataFrame(_base_columns("rt"))
        df["table_name"] = name
        df["partition_id"] = [random.randint(0, 31) for _ in range(ROW_COUNT)]
        lines = df.to_json(orient="records", lines=True)
        (eh_dir / f"{name}.ndjson").write_text(lines, encoding="utf-8")
    print(f"Event Hub capture -> {eh_dir}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="data/landing", help="Landing folder path")
    args = parser.parse_args()
    random.seed(SEED)
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)

    generate_realtime_tables(out)
    generate_blob_sources(out)
    generate_rest_api_mock(out)
    generate_cosmos_json(out)
    generate_sql_scripts(out)
    generate_event_hub_ndjson(out)

    summary = {
        "sources": 5,
        "source_types": ["azure_sql", "blob_storage", "rest_api", "cosmos_db", "event_hub"],
        "realtime_tables": TABLE_COUNT,
        "rows_per_table": ROW_COUNT,
        "columns_per_table": COLUMN_COUNT,
        "generated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    }
    (out / "generation_summary.json").write_text(json.dumps(summary, indent=2))
    print("Done.", json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
