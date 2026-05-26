# Dataflow — ADF + Azure Databricks Medallion Architecture

End-to-end data platform ingesting **5 sources** into **Bronze → Silver → Gold** with batch + realtime (10 tables × 10,000 rows × 20 columns).

**Full documentation:** See [DOCUMENTATION.md](DOCUMENTATION.md) (v2.0) — theory, 30+ flow diagrams, complete tables, design decisions, security, glossary, and study notes.

## Architecture

```mermaid
flowchart LR
  subgraph sources [5 Sources]
    SQL[Azure SQL]
    BLOB[Blob CSV JSON Parquet]
    REST[REST API]
    COSMOS[Cosmos DB]
    EH[Event Hub Capture]
  end

  subgraph adf [Azure Data Factory]
    PL1[PL_Ingest_Source1]
    PL2[PL_Ingest_Source2]
    PL3[PL_Ingest_Source3]
    PL4[PL_Ingest_Source4]
    PL5[PL_Ingest_Source5 Realtime]
    MASTER[PL_Master_Orchestration]
    SG[PL_Medallion_Silver_Gold]
  end

  subgraph adb [Azure Databricks]
    BR[Bronze Delta]
    SV[Silver Delta]
    GD[Gold Delta]
  end

  SQL --> PL1 --> BR
  BLOB --> PL2 --> BR
  REST --> PL3 --> BR
  COSMOS --> PL4 --> BR
  EH --> PL5 --> BR
  MASTER --> PL1 & PL2 & PL3 & PL4
  MASTER --> PL5
  MASTER --> SG
  BR --> SV --> GD
```

## Repository layout

| Path | Description |
|------|-------------|
| `adf/linkedServices/` | 7 linked services (Blob, SQL, Databricks, REST, Cosmos, Event Hub capture, Key Vault) |
| `adf/datasets/` | Parameterized datasets |
| `adf/pipelines/` | 7 pipelines (5 ingest + silver/gold + master) |
| `adf/triggers/` | Daily batch + 5-min realtime |
| `databricks/notebooks/` | Bronze, realtime stream, silver, gold |
| `scripts/generate_sample_data.py` | Sample + realtime seed data |
| `data/landing/` | Generated files (after running script) |

## Quick start

### 1. Generate sample data

```powershell
cd c:\Users\Admin\Dataflow
pip install -r scripts\requirements.txt
python scripts\generate_sample_data.py --output data\landing
```

Generates:
- **10 realtime tables** — 10,000 rows × 20 columns each (parquet)
- **Blob** — CSV, JSON, Parquet
- **REST mock** — JSON payloads
- **Cosmos mock** — JSON documents
- **SQL** — CSV + DDL
- **Event Hub capture** — NDJSON per stream

### 2. Configure Azure

Edit `config/parameters.json` with your subscription, storage account, Databricks workspace URL, and cluster ID.

Store secrets in Key Vault:
- `StorageConnectionString`
- `SqlConnectionString`
- `CosmosConnectionString`
- `EventHubCaptureStorageConnectionString`

### 3. Deploy ADF

Import JSON from `adf/pipelines/` and `adf/linkedServices/` in **ADF Studio → Author → + → Import**, or run:

```powershell
.\scripts\deploy_adf.ps1 -ResourceGroup rg-dataflow-medallion -FactoryName adf-medallion-factory
```

### 4. Upload landing data

```powershell
.\scripts\upload_to_storage.ps1 -StorageAccount stdataflowmedallion
```

### 5. Deploy Databricks notebooks

Upload `databricks/notebooks/*.py` to `/Shared/medallion/` in your workspace.

### 6. Run master pipeline

Trigger **PL_Master_Orchestration** (or wait for `TR_Schedule_Daily_Medallion`).

## Pipelines

| Pipeline | Source | Transformations |
|----------|--------|-----------------|
| `PL_Ingest_Source1_AzureSql` | Azure SQL | Partitioned copy, parallel ForEach |
| `PL_Ingest_Source2_BlobStorage` | Blob | CSV/JSON/Parquet → Parquet bronze |
| `PL_Ingest_Source3_RestApi` | REST | Pagination, flatten JSON |
| `PL_Ingest_Source4_CosmosDb` | Cosmos | SQL API query |
| `PL_Ingest_Source5_EventHub_Realtime` | Event Hub | Streaming + micro-batch |
| `PL_Medallion_Silver_Gold` | All | Databricks silver + gold |
| `PL_Master_Orchestration` | All 5 | Parallel ingest → silver/gold |

## Databricks transformations

**Bronze:** raw append, file metadata, partitioning  
**Silver:** dedupe, type cast, DQ flags, joins, pivot, window functions, Delta MERGE  
**Gold:** `dim_date`, `dim_region`, `fact_daily_kpi`, `realtime_dashboard`, `ml_tenant_features`

## Realtime spec

| Attribute | Value |
|-----------|-------|
| Tables | 10 |
| Rows per table | 10,000 |
| Columns per table | 20 |
| Micro-batch trigger | 5 minutes (`TR_Tumbling_Realtime`) |
