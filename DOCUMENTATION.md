# Dataflow Medallion Platform — Technical Documentation

**Version:** 2.0.0  
**Last updated:** 2026-05-26  
**Scope:** Azure Data Factory (ADF) + Azure Databricks (ADB) + Medallion Architecture (Bronze → Silver → Gold)  
**Document type:** Technical reference, architecture theory, operational runbook

---

## Table of Contents

### Part I — Overview & Theory
1. [Executive Summary](#1-executive-summary)
1A. [Theory & Foundational Concepts](#1a-theory--foundational-concepts)
1B. [Project Deep Dive](#1b-project-deep-dive)
2. [Solution Architecture](#2-solution-architecture)
   - [2.4–2.15 Flow diagrams & master tables](#24-full-end-to-end-flow-batch--realtime)
3. [Repository Structure](#3-repository-structure)
4. [Data Sources (5)](#4-data-sources-5)
5. [Data Model & Schema](#5-data-model--schema)
6. [Medallion Layers](#6-medallion-layers)
7. [Azure Data Factory](#7-azure-data-factory)
8. [Azure Databricks](#8-azure-databricks)
9. [Transformations Catalog](#9-transformations-catalog)
10. [Realtime Processing](#10-realtime-processing)
11. [Sample Data Generation](#11-sample-data-generation)
12. [Configuration & Secrets](#12-configuration--secrets)
13. [Deployment Guide](#13-deployment-guide)
14. [Operations & Monitoring](#14-operations--monitoring)
15. [Pipeline JSON Reference](#15-pipeline-json-reference)
16. [Troubleshooting](#16-troubleshooting)

### Part II — Design, Theory & Extended Reference
17. [Design Decisions & Rationale](#17-design-decisions--rationale)
18. [Non-Functional Requirements](#18-non-functional-requirements)
19. [Security, Governance & Compliance](#19-security-governance--compliance)
20. [Cost, Performance & Scaling](#20-cost-performance--scaling)
21. [Extended Flow Diagrams](#21-extended-flow-diagrams)
22. [Component Notes & Deep Reference](#22-component-notes--deep-reference)
23. [Glossary, FAQ & Study Notes](#23-glossary-faq--study-notes)

---

## 1. Executive Summary

> **Reading guide:** Start with [Section 1A (Theory)](#1a-theory--foundational-concepts) for concepts, [Section 1B (Project)](#1b-project-deep-dive) for scope/goals, [Section 2.4+ (Flows)](#24-full-end-to-end-flow-batch--realtime) for diagrams, and [Section 23 (Glossary)](#23-glossary-faq--study-notes) for quick revision.

This project implements an enterprise **Medallion data architecture** on Azure:

| Layer | Technology | Purpose |
|-------|------------|---------|
| **Ingestion** | Azure Data Factory | Copy/load from 5 heterogeneous sources |
| **Bronze** | ADLS Gen2 + Delta Lake | Raw, append-only, lineage metadata |
| **Silver** | Databricks PySpark | Cleansed, conformed, deduplicated entities |
| **Gold** | Databricks PySpark | Analytics-ready facts, dimensions, KPIs |

### Key metrics

| Metric | Value |
|--------|-------|
| Data sources | 5 (SQL, Blob, REST, Cosmos, Event Hub) |
| ADF pipelines | 7 |
| ADF linked services | 7 |
| ADF datasets | 6 |
| ADF triggers | 2 |
| Realtime tables | 10 |
| Rows per realtime table | 10,000 |
| Columns per table | 20 |
| Total realtime rows | 100,000 |
| Documentation sections | 23 + 5 appendices |
| Mermaid diagrams | 30+ |

### 1.1 What this project demonstrates

| Capability | Evidence in repo |
|------------|------------------|
| Multi-source ingestion | 5 ADF ingest pipelines + linked services |
| Lakehouse storage | ADLS paths + Delta tables in notebooks |
| Batch orchestration | `PL_Master_Orchestration` + daily trigger |
| Near-real-time path | Event Hub pipeline + 5-min trigger |
| Data quality | Silver DQ flags, soft-delete filter, dedupe |
| Dimensional modeling | Gold `dim_*` + `fact_daily_kpi` |
| ML feature preparation | `gold.ml_tenant_features` |
| Reproducible demo data | `scripts/generate_sample_data.py` |
| Operational metadata | `sql/meta/001_pipeline_watermark.sql` |

### 1.2 Information lifecycle (conceptual)

```mermaid
flowchart LR
    CREATE[Data created in source systems] --> INGEST[ADF ingest]
    INGEST --> STORE[Bronze store raw]
    STORE --> REFINE[Silver refine]
    REFINE --> PUBLISH[Gold publish]
    PUBLISH --> CONSUME[BI / ML consume]
    CONSUME --> FEEDBACK[Feedback new requirements]
    FEEDBACK --> REFINE
```

---

## 1A. Theory & Foundational Concepts

This section explains **why** the Dataflow project is built the way it is: core data-engineering theory, medallion/lakehouse principles, and how Azure services implement those ideas in this codebase.

### 1A.1 Data Engineering & Lakehouse Theory

#### What is a data platform?

A **data platform** is the set of systems that move data from operational sources (databases, APIs, files, streams) to analytical consumers (BI dashboards, ML models, reports). Modern platforms optimize for:

| Goal | Meaning | How this project addresses it |
|------|---------|--------------------------------|
| **Scale** | Handle growing volume | Partitioned Copy, Spark, Delta |
| **Reliability** | Predictable, repeatable runs | ADF orchestration, checkpoints, watermarks |
| **Governance** | Know what data exists and who owns it | Unity Catalog, lineage columns |
| **Latency** | Fresh data when needed | Batch daily + 5-min realtime path |
| **Cost** | Pay for what you use | Parquet compression, partitioned storage |

#### Data warehouse vs data lake vs lakehouse

```mermaid
flowchart LR
    subgraph DW["Data Warehouse"]
        DW1[Structured only]
        DW2[Schema-on-write]
        DW3[SQL analytics]
    end
    subgraph DL["Data Lake"]
        DL1[Any format]
        DL2[Schema-on-read]
        DL3[Cheap storage]
    end
    subgraph LH["Lakehouse"]
        LH1[Any format + ACID]
        LH2[Delta Lake tables]
        LH3[SQL + ML + streaming]
    end
    DW --> LH
    DL --> LH
```

| Concept | Definition | This project |
|---------|------------|--------------|
| **Data warehouse** | Curated relational store for reporting | Gold layer (`fact_daily_kpi`, dimensions) |
| **Data lake** | Low-cost object storage for raw files | ADLS `landing/`, `bronze/` paths |
| **Lakehouse** | Lake economics + warehouse reliability | **Delta Lake** on ADLS + Unity Catalog |

**Theory note:** The lakehouse pattern (Databricks) adds **ACID transactions**, **time travel**, and **unified batch/stream** on open formats (Parquet). All medallion tables in this project use Delta for exactly that reason.

#### ETL vs ELT

| Pattern | Where transform runs | When to use | This project |
|---------|---------------------|-------------|--------------|
| **ETL** | Extract → Transform → Load (outside warehouse) | Legacy, heavy pre-processing | Partially: ADF Copy is light ETL (format conversion) |
| **ELT** | Extract → Load raw → Transform in engine | Cloud scale, flexible schema | **Primary pattern:** load Bronze raw, transform in Databricks |

```mermaid
flowchart LR
    subgraph ETL["ETL (traditional)"]
        E1[Source] --> T1[Transform server]
        T1 --> L1[Warehouse]
    end
    subgraph ELT["ELT (this project)"]
        E2[Source] --> L2[Bronze raw]
        L2 --> T2[Databricks Spark]
        T2 --> L3[Silver / Gold]
    end
```

**Why ELT here:** Five sources have different schemas. Bronze accepts all variants; Silver applies a **single conformed model** after data is centralized.

---

### 1A.2 Medallion Architecture Theory

The **Medallion Architecture** (Databricks) organizes data into three quality tiers—named after Olympic medals—to manage complexity as data matures.

```mermaid
flowchart TB
    subgraph Bronze["Bronze — Raw"]
        B1[Immutable ingest]
        B2[Source fidelity]
        B3[Audit / replay]
    end
    subgraph Silver["Silver — Refined"]
        S1[Cleaned types]
        S2[Deduplicated]
        S3[Business rules]
    end
    subgraph Gold["Gold — Curated"]
        G1[Aggregated KPIs]
        G2[Star schema]
        G3[ML features]
    end
    Bronze -->|"Progressive enrichment"| Silver
    Silver -->|"Business semantics"| Gold
```

#### Bronze layer theory

| Principle | Explanation | Implementation in Dataflow |
|-----------|-------------|---------------------------|
| **Append-mostly** | History preserved for compliance | Delta `mode("append")` in `01_bronze_ingest` |
| **Schema evolution** | Sources change over time | `mergeSchema: true` |
| **Lineage** | Trace file/run origin | `_source_system`, `_bronze_file`, `_bronze_ingest_ts` |
| **No business rules** | Avoid baking logic too early | Filters/DQ only in Silver |

#### Silver layer theory

| Principle | Explanation | Implementation |
|-----------|-------------|----------------|
| **Conformed dimensions** | Same meaning across sources | `unionByName` + standard column names |
| **Idempotency** | Re-run produces same result | Overwrite/MERGE on PK |
| **Data quality** | Measure trust | `_dq_amount_valid`, `_dq_region_valid` |
| **PII handling** | Privacy by design | `sha2(referrer)` in silver realtime |

#### Gold layer theory

| Principle | Explanation | Implementation |
|-----------|-------------|----------------|
| **Denormalized for read** | Fast BI queries | `fact_daily_kpi` pre-aggregated |
| **Grain definition** | One fact row = one business event at a level | Daily grain per region/channel |
| **Separation of concerns** | Silver = reusable; Gold = use-case specific | Dashboard vs ML feature tables |

#### Why three layers instead of one?

| If you skip… | Risk |
|--------------|------|
| Bronze | Cannot replay or debug source issues; no audit trail |
| Silver | Every report re-implements cleansing; inconsistent KPIs |
| Gold | Analysts query raw data; slow, error-prone BI |

---

### 1A.3 Batch vs Streaming Theory

| Dimension | Batch processing | Stream / micro-batch processing |
|-----------|------------------|--------------------------------|
| **Data arrival** | Bounded dataset per run | Unbounded, continuous |
| **Latency** | Minutes to hours | Seconds to minutes |
| **Complexity** | Simpler fault tolerance | Checkpoints, watermarks, late data |
| **Cost** | Predictable (scheduled) | Always-on or frequent triggers |
| **This project** | Sources 1–4, daily master | Source 5, 5-min tumbling window |

```mermaid
flowchart TB
    subgraph Lambda["Lambda-style (this project)"]
        BATCH[Batch path daily]
        SPEED[Speed path 5 min]
        SERVING[Gold serving tables]
    end
    BATCH --> SERVING
    SPEED --> SERVING
```

**Micro-batch theory:** Structured Streaming with `processingTime='30 seconds'` and ADF `Wait` of 5 minutes is a **hybrid**: not true sub-second streaming, but simpler operations than always-on Flink/Spark Streaming jobs. Suitable for near-real-time dashboards (10 tables, 10k rows each in sample).

#### Event Hub capture theory

1. Producers publish events to Event Hub partitions.
2. **Capture** writes Avro/JSON to ADLS automatically (durable log).
3. ADF or Autoloader reads capture files (batch of files = micro-batch).
4. Checkpoints store offset state for exactly-once semantics.

---

### 1A.4 Azure Data Factory Theory

**Azure Data Factory (ADF)** is a cloud **control plane** for data movement and orchestration—not a compute engine for heavy transforms.

| Concept | Theory | In this project |
|---------|--------|-----------------|
| **Pipeline** | DAG of activities | 7 pipelines, master orchestrates children |
| **Activity** | Unit of work (Copy, Notebook, etc.) | Copy, DatabricksNotebook, ExecutePipeline |
| **Linked service** | Connection definition | 7 connections (SQL, Blob, DBX, …) |
| **Dataset** | Schema + location abstraction | Parameterized paths |
| **Trigger** | Schedule or event start | Daily + 5-min |
| **Integration Runtime (IR)** | Compute for Copy/Web | AutoResolve IR (Azure-managed) |

```mermaid
flowchart TD
    TR[Trigger] --> P[Pipeline]
    P --> A1[Activity: Copy]
    P --> A2[Activity: Databricks Notebook]
    P --> A3[Activity: ExecutePipeline]
    A1 --> DS[Dataset]
    DS --> LS[Linked Service]
    LS --> KV[Key Vault secrets]
```

**Orchestration vs compute split:**

| Responsibility | Service | Reason |
|----------------|---------|--------|
| Schedule, retry, dependency, monitor | ADF | Built-in ops UI, low-code |
| Join, aggregate, ML, complex SQL | Databricks | Distributed Spark |
| Cheap durable storage | ADLS Gen2 | Parquet/Delta files |

**ExecutePipeline pattern:** `PL_Master_Orchestration` runs four ingest pipelines **in parallel** (same `dependsOn` parent, no cross-dependencies). This minimizes wall-clock time vs sequential ingest.

---

### 1A.5 Databricks & Delta Lake Theory

#### Apache Spark on Databricks

**Spark** distributes DataFrame operations across a cluster. **Databricks** adds:

- Managed clusters / serverless
- Unity Catalog (governance)
- Optimized Delta I/O
- Notebook collaboration

| Operation type | Example in project | API |
|----------------|-------------------|-----|
| Narrow transform | `withColumn`, `filter` | Column expressions |
| Wide transform | `groupBy`, `join` | Shuffle across nodes |
| Action | `count`, `write` | Triggers execution |

#### Delta Lake ACID theory

Delta Lake is **Parquet files + transaction log** (`_delta_log/`).

| ACID property | Delta mechanism | Benefit |
|---------------|-----------------|---------|
| Atomicity | Commit or rollback per version | No partial writes visible |
| Consistency | Schema enforcement optional | Reliable reads |
| Isolation | Snapshot isolation per reader | Concurrent reads during write |
| Durability | ADLS persistence | Survives failures |

**MERGE (upsert) theory:** `04_silver_transform_all` uses Delta MERGE for **slowly changing dimensions / CDC**—when `customer_id` exists, update; else insert. This is the standard pattern for conformed entities fed by multiple batch loads.

#### Unity Catalog theory

```
metallion_catalog          ← Catalog (top-level governance boundary)
├── bronze                 ← Schema (bronze layer tables)
├── silver
└── gold
```

| Object | Purpose |
|--------|---------|
| Catalog | Org/project boundary, audit |
| Schema | Layer or domain grouping |
| Table | Managed or external Delta table |
| Permissions | GRANT SELECT on gold to analysts |

---

### 1A.6 Data Quality & Governance Theory

#### Data quality dimensions (DMAIC-style)

| Dimension | Question | Silver implementation |
|-----------|----------|----------------------|
| **Completeness** | Are required fields present? | `isNotNull` on PK |
| **Validity** | Values in allowed set? | `_dq_region_valid`, `_dq_amount_valid` |
| **Consistency** | Same rules everywhere? | `UPPER(TRIM(region_code))` |
| **Timeliness** | Fresh enough? | Watermark table, `ingest_ts` |
| **Uniqueness** | One row per entity? | `row_number()` dedupe |

#### Governance flow

```mermaid
flowchart LR
    SRC[Sources] --> BRZ[Bronze audit]
    BRZ --> DQ[Silver DQ flags]
    DQ --> GLD[Gold certified tables]
    GLD --> BI[Power BI / ML]
    META[meta.pipeline_watermark] --> OPS[Operations]
```

---

## 1B. Project Deep Dive

### 1B.1 Business context & problem statement

**Context:** An e-commerce / multi-tenant operational platform generates data across relational DBs, files, APIs, NoSQL, and live event streams.

**Problems without a unified platform:**

| Problem | Impact |
|---------|--------|
| Data silos | Cannot get single view of customer/order metrics |
| Inconsistent definitions | Revenue differs between reports |
| Manual extracts | Error-prone, not scalable |
| No near-real-time view | Operations cannot see live order health |
| Compliance risk | PII in raw exports |

**Solution (this project):** A single **Medallion lakehouse** on Azure that ingests five source types, applies standardized cleansing, and publishes gold KPI and realtime dashboard tables.

### 1B.2 Project goals & success criteria

| Goal ID | Goal | Success metric |
|---------|------|----------------|
| G1 | Ingest all 5 sources reliably | 99% pipeline success rate |
| G2 | Bronze audit trail | 100% runs have `_bronze_ingest_ts` |
| G3 | Conformed silver model | `detail_all_sources` row count within 5% of bronze after DQ |
| G4 | Gold KPIs for BI | `fact_daily_kpi` refreshed daily by 04:00 UTC |
| G5 | Realtime visibility | `realtime_dashboard` updated every 5 minutes |
| G6 | Sample-scale proof | 10 tables × 10k rows × 20 cols generated and processed |

### 1B.3 Scope

#### In scope

| Item | Details |
|------|---------|
| ADF pipelines | 7 pipelines, 2 triggers, 7 linked services |
| Databricks | 6 notebooks (config + bronze/silver/gold) |
| Storage | ADLS medallion container (landing, bronze, silver, gold, checkpoints) |
| Sample data | Python generator for all sources |
| Metadata | SQL watermark stored procedure |
| Documentation | README, DOCUMENTATION.md |

#### Out of scope (future work)

| Item | Reason |
|------|--------|
| Production Azure provisioning | Placeholders in config |
| Power BI semantic model | Consumer not included |
| CI/CD for ADF ARM | Manual import documented |
| Private Endpoints / VNet injection | Enterprise network phase |
| Data catalog (Purview) integration | Governance phase 2 |

### 1B.4 Stakeholders & consumers

```mermaid
flowchart TB
    DE[Data Engineers] --> BRZ[Bronze / Silver pipelines]
    AE[Analytics Engineers] --> SLV[Silver / Gold models]
    BA[Business Analysts] --> GLD[Gold KPI tables]
    DS[Data Scientists] --> ML[ml_tenant_features]
    OPS[Operations] --> RT[realtime_dashboard]
```

| Role | Primary artifacts | Typical query |
|------|-------------------|---------------|
| Data engineer | ADF, notebooks, `bronze.*` | Debug failed Copy activity |
| Analytics engineer | `silver.*`, `gold.*` | Build new aggregates |
| BI developer | `gold.fact_daily_kpi` | Connect Power BI |
| ML engineer | `gold.ml_tenant_features` | Feature store export |
| Ops | `gold.realtime_dashboard` | Monitor order pipeline health |

### 1B.5 Assumptions & constraints

| ID | Assumption / constraint |
|----|-------------------------|
| A1 | Azure subscription and RG `rg-dataflow-medallion` exist |
| A2 | Storage account supports hierarchical namespace (ADLS Gen2) |
| A3 | Databricks workspace has Unity Catalog enabled |
| A4 | Source systems reachable from Azure IR / VNet |
| A5 | Sample REST API URL may be mocked (`api.example.com`) |
| C1 | Daily batch window acceptable for sources 1–4 |
| C2 | 5-minute latency acceptable for “realtime” path |
| C3 | 20-column conformed schema agreed across domains |

### 1B.6 Project artifact inventory (complete)

| Category | Count | Location |
|----------|-------|----------|
| ADF linked services | 7 | `adf/linkedServices/` |
| ADF datasets | 6 | `adf/datasets/` |
| ADF pipelines | 7 | `adf/pipelines/` |
| ADF triggers | 2 | `adf/triggers/` |
| Databricks notebooks | 6 | `databricks/notebooks/` |
| SQL scripts | 1 | `sql/meta/` |
| Python scripts | 3 | `scripts/` |
| Config files | 2 | `config/`, `adf/publish_config.json` |
| Generated data dirs | 6+ | `data/landing/` |
| Documentation | 2 | `README.md`, `DOCUMENTATION.md` |

---

## 2. Solution Architecture

### 2.1 High-level diagram

```mermaid
flowchart TB
    subgraph Sources["5 Data Sources"]
        S1["Source 1: Azure SQL"]
        S2["Source 2: Blob Storage"]
        S3["Source 3: REST API"]
        S4["Source 4: Cosmos DB"]
        S5["Source 5: Event Hub"]
    end

    subgraph ADF["Azure Data Factory"]
        PL1["PL_Ingest_Source1_AzureSql"]
        PL2["PL_Ingest_Source2_BlobStorage"]
        PL3["PL_Ingest_Source3_RestApi"]
        PL4["PL_Ingest_Source4_CosmosDb"]
        PL5["PL_Ingest_Source5_EventHub_Realtime"]
        MASTER["PL_Master_Orchestration"]
        SG["PL_Medallion_Silver_Gold"]
    end

    subgraph Storage["ADLS Gen2 — medallion container"]
        LAND["landing/"]
        BRZ["bronze/"]
        SLV["silver/"]
        GLD["gold/"]
        CKPT["checkpoints/"]
    end

    subgraph ADB["Azure Databricks"]
        NB1["01_bronze_ingest"]
        NB2["02_bronze_realtime_stream"]
        NB3["03_silver_realtime_transform"]
        NB4["04_silver_transform_all"]
        NB5["05_gold_analytics"]
    end

    subgraph UC["Unity Catalog"]
        CAT["medallion_catalog"]
        SCH_B["bronze schema"]
        SCH_S["silver schema"]
        SCH_G["gold schema"]
    end

    S1 --> PL1
    S2 --> PL2
    S3 --> PL3
    S4 --> PL4
    S5 --> PL5

    PL1 & PL2 & PL3 & PL4 --> MASTER
    PL5 --> MASTER
    MASTER --> SG

    PL1 & PL2 & PL3 & PL4 & PL5 --> LAND
    PL1 & PL2 & PL3 & PL4 & PL5 --> BRZ

    SG --> NB4
    SG --> NB5
    PL5 --> NB2
    PL1 & PL2 & PL3 & PL4 --> NB1

    NB1 & NB2 --> BRZ
    NB3 & NB4 --> SLV
    NB5 --> GLD

    BRZ --> SCH_B
    SLV --> SCH_S
    GLD --> SCH_G
    CAT --> SCH_B & SCH_S & SCH_G
```

### 2.2 End-to-end data flow

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│ Azure SQL   │    │ Blob CSV/   │    │ REST API    │    │ Cosmos DB   │    │ Event Hub   │
│ 3 tables    │    │ JSON/Parquet│    │ 3 entities  │    │ 3 collections│   │ 10 streams  │
└──────┬──────┘    └──────┬──────┘    └──────┬──────┘    └──────┬──────┘    └──────┬──────┘
       │                  │                  │                  │                  │
       └──────────────────┴──────────────────┴──────────────────┴──────────────────┘
                                          │
                                   ADF Copy / Notebook
                                          ▼
                              ┌───────────────────────┐
                              │  BRONZE (raw Delta)   │
                              │  + lineage columns    │
                              └───────────┬───────────┘
                                          │
                              Databricks Silver notebooks
                                          ▼
                              ┌───────────────────────┐
                              │  SILVER (cleansed)    │
                              │  dedupe, DQ, joins    │
                              └───────────┬───────────┘
                                          │
                              Databricks Gold notebook
                                          ▼
                              ┌───────────────────────┐
                              │  GOLD (analytics)     │
                              │  facts, dims, KPIs    │
                              └───────────────────────┘
```

### 2.3 Orchestration flow (master pipeline)

```mermaid
sequenceDiagram
    participant T as Trigger
    participant M as PL_Master_Orchestration
    participant S1 as Source1 SQL
    participant S2 as Source2 Blob
    participant S3 as Source3 REST
    participant S4 as Source4 Cosmos
    participant S5 as Source5 Realtime
    participant SG as PL_Medallion_Silver_Gold

    T->>M: Start (daily or manual)
    M->>M: Set_RunId
    par Parallel ingest
        M->>S1: ExecutePipeline
        M->>S2: ExecutePipeline
        M->>S3: ExecutePipeline
        M->>S4: ExecutePipeline
    end
    S1-->>M: Completed
    S2-->>M: Completed
    S3-->>M: Completed
    S4-->>M: Completed
    alt runRealtime = true
        M->>S5: ExecutePipeline
        S5-->>M: Completed
    end
    M->>SG: Silver + Gold transforms
    SG-->>M: Succeeded
    M->>M: Web_Notify_Success
```

---

### 2.4 Full End-to-End Flow (Batch + Realtime)

This diagram shows **both** processing paths: daily batch (sources 1–4 + silver/gold) and continuous realtime (source 5).

```mermaid
flowchart LR
    subgraph BATCH["Batch path — Daily 02:00 UTC"]
        direction TB
        B1[Sources 1-4] --> B2[ADF Copy to Bronze Parquet]
        B2 --> B3[Notebook 01_bronze_ingest]
        B3 --> B4[Notebook 04_silver_transform_all]
        B4 --> B5[Notebook 05_gold_analytics]
        B5 --> B6[Watermark SP]
    end

    subgraph RT["Realtime path — Every 5 min"]
        direction TB
        R1[Event Hub] --> R2[Capture to ADLS NDJSON]
        R2 --> R3[ADF Copy + Notebook 02_stream]
        R3 --> R4[Notebook 03_silver_realtime]
        R4 --> R5[Gold dashboard refresh]
    end

    BATCH --> UC[(Unity Catalog)]
    RT --> UC
```

#### Full platform flow table (step-by-step)

| Step | Phase | Component | Action | Input | Output | Duration (est.) |
|------|-------|-----------|--------|-------|--------|-----------------|
| 1 | Init | `TR_Schedule_Daily_Medallion` | Fire at 02:00 UTC | Schedule | `PL_Master_Orchestration` run | — |
| 2 | Init | `PL_Master_Orchestration` | `Set_RunId` | `pipeline().RunId` | Variable `pipelineRunId` | &lt; 1 sec |
| 3 | Ingest | Sources 1–4 (parallel) | `ExecutePipeline` × 4 | Source systems | Bronze Parquet + Delta | 15–45 min |
| 4 | Ingest | `If_RunRealtime` | Check `runRealtime=true` | Parameter | Branch to Source 5 | &lt; 1 sec |
| 5 | Ingest | `PL_Ingest_Source5` | Copy + stream + silver micro-batch | Event Hub capture | `bronze.rt_*`, `silver.rt_*` | 10–20 min |
| 6 | Transform | `PL_Medallion_Silver_Gold` | `04_silver_transform_all` | Bronze tables | Silver tables | 20–60 min |
| 7 | Transform | `PL_Medallion_Silver_Gold` | `05_gold_analytics` | Silver tables | Gold star schema | 10–30 min |
| 8 | Metadata | `SP_Update_Gold_Watermark` | MERGE watermark row | `utcnow()` | `meta.pipeline_watermark` | &lt; 5 sec |
| 9 | Notify | `Web_Notify_Success` | POST webhook | Run status JSON | HTTP 200 | &lt; 5 sec |
| RT-1 | Init | `TR_Tumbling_Realtime` | Fire every 5 min | Schedule | `PL_Ingest_Source5` run | — |
| RT-2 | Ingest | `Copy_EventHubCapture_Seed` | NDJSON → Parquet | `landing/eventhub_capture/` | `bronze/event_hub/` | 2–5 min |
| RT-3 | Stream | `02_bronze_realtime_stream` | Autoloader + foreachBatch | NDJSON stream | `bronze.rt_{table}` append | 1–3 min |
| RT-4 | Wait | `Wait_MicroBatch` | Sleep N minutes | `microBatchIntervalMinutes` | — | 5 min |
| RT-5 | Silver | `03_silver_realtime_transform` | Dedupe + DQ per table | Bronze rt | Silver rt | 5–15 min |

#### Volume flow table (records per run)

| Layer | Source / Table group | Entities | Rows (per entity) | Total rows |
|-------|----------------------|----------|-------------------|------------|
| Landing | Realtime batch seed | 10 tables | 10,000 | **100,000** |
| Landing | SQL CSV | 3 tables | 10,000 | 30,000 |
| Landing | Blob files | 3 files | 10,000 (varies JSON: 5k) | ~25,000 |
| Landing | REST JSON | 3 entities | 2,000 records each | 6,000 |
| Landing | Cosmos JSON | 3 collections | 3,000 docs each | 9,000 |
| Landing | Event Hub NDJSON | 5 streams | 10,000 lines each | 50,000 |
| Bronze | All sources (Delta) | 14+ tables | As landed + lineage cols | ~220,000+ |
| Silver | `detail_all_sources` | 1 unified | Deduplicated | ~200,000 |
| Silver | `rt_*` | 10 tables | 9,950 avg (50 deleted filtered) | ~99,500 |
| Gold | `fact_daily_kpi` | Aggregated | By date/region/channel | Hundreds |
| Gold | `ml_tenant_features` | 50 tenants | 1 row per tenant | 50 |

---

### 2.5 Master Pipeline Activity DAG

```mermaid
flowchart TD
    START([Trigger / Manual Run]) --> A1[Set_RunId]

    A1 --> S1[Ingest_Source1_Sql]
    A1 --> S2[Ingest_Source2_Blob]
    A1 --> S3[Ingest_Source3_Rest]
    A1 --> S4[Ingest_Source4_Cosmos]

    S1 --> GATE{All 4 Completed?}
    S2 --> GATE
    S3 --> GATE
    S4 --> GATE

    GATE --> IF{runRealtime?}
    IF -->|Yes| S5[Ingest_Source5_Realtime]
    IF -->|No| SG
    S5 --> SG[Medallion_Silver_Gold]

    SG --> OK[Set_OverallStatus_Success]
    OK --> WEB[Web_Notify_Success]
    WEB --> END([End])

    style S1 fill:#e1f5fe
    style S2 fill:#e1f5fe
    style S3 fill:#e1f5fe
    style S4 fill:#e1f5fe
    style S5 fill:#fff3e0
    style SG fill:#e8f5e9
```

#### Master pipeline — activity dependency table

| # | Activity | Type | Depends on | On success → | On failure → |
|---|----------|------|------------|--------------|--------------|
| 1 | `Set_RunId` | SetVariable | — | Activities 2–5 | Pipeline fails |
| 2 | `Ingest_Source1_Sql` | ExecutePipeline | 1 | Wait for 3–5 | Mark Completed (batch gate) |
| 3 | `Ingest_Source2_Blob` | ExecutePipeline | 1 | Wait for 2,4–5 | Mark Completed |
| 4 | `Ingest_Source3_Rest` | ExecutePipeline | 1 | Wait for 2–3,5 | Mark Completed |
| 5 | `Ingest_Source4_Cosmos` | ExecutePipeline | 1 | Wait for 2–4 | Mark Completed |
| 6 | `If_RunRealtime` | IfCondition | 2–5 Completed | 7 or 8 | — |
| 7 | `Ingest_Source5_Realtime` | ExecutePipeline | 6 (true) | 8 | Pipeline fails |
| 8 | `Medallion_Silver_Gold` | ExecutePipeline | 6 or 7 | 9 | Pipeline fails |
| 9 | `Set_OverallStatus_Success` | SetVariable | 8 | 10 | — |
| 10 | `Web_Notify_Success` | WebActivity | 9 | End | Logged warning |

---

### 2.6 Per-Source Ingest Flows (5)

#### Source 1 — Azure SQL flow

```mermaid
flowchart TD
    SQL[(Azure SQL DB)] --> Q[Dynamic SQL Query + tenant_id partition]
    Q --> COPY[Copy_Sql_To_Bronze x3 tables]
    COPY --> PQ[ADLS bronze/azure_sql/yyyy/MM/dd/HH/data.parquet]
    PQ --> NB[01_bronze_ingest source_system=azure_sql]
    NB --> DT[(bronze.azure_sql_raw Delta)]
```

| Step | Activity | Entity | Source path | Sink path |
|------|----------|--------|-------------|-----------|
| 1 | `Set_IngestTimestamp` | — | — | Variable `ingestTimestamp` |
| 2 | `Copy_Sql_To_Bronze` | `dim_customer` | `dbo.dim_customer` | `bronze/azure_sql/dim_customer/...` |
| 3 | `Copy_Sql_To_Bronze` | `fact_sales` | `dbo.fact_sales` | `bronze/azure_sql/fact_sales/...` |
| 4 | `Copy_Sql_To_Bronze` | `dim_product` | `dbo.dim_product` | `bronze/azure_sql/dim_product/...` |
| 5 | `Log_Copy_Metrics` | Each table | `rowsCopied` | Variable `rowCount` |
| 6 | `DB_Bronze_Sql_Notebook` | All | Parquet glob | `medallion_catalog.bronze.azure_sql_raw` |

#### Source 2 — Blob Storage flow

```mermaid
flowchart TD
  subgraph files[Landing Files]
    F1[transactions.csv]
    F2[web_events.json]
    F3[marketing_leads.parquet]
  end
  files --> FE[ForEach_LandingFiles]
  FE --> C[Copy_Blob_To_Bronze]
  C --> P[Parquet bronze/blob_storage/]
  P --> N[01_bronze_ingest blob_storage]
  N --> D[(bronze.blob_storage_raw)]
```

| File | Format | ADF source type | Bronze entity folder |
|------|--------|-----------------|----------------------|
| `transactions.csv` | DelimitedText | `DelimitedTextSource` | `blob_storage/transactions_csv/` |
| `web_events.json` | JSON | `JsonSource` | `blob_storage/web_events_json/` |
| `marketing_leads.parquet` | Parquet | `ParquetSource` | `blob_storage/marketing_leads_parquet/` |

#### Source 3 — REST API flow

```mermaid
flowchart TD
    API[REST API v1] --> W[Web_Get_Entity GET]
    W --> C[Copy_Rest_To_Bronze]
    C --> P[Parquet bronze/rest_api/]
    P --> N[01_bronze_ingest rest_api]
    N --> D[(bronze.rest_api_raw)]

    subgraph pagination[Pagination]
        P1[Offset from BODY paging.nextOffset]
        P2[End when data array empty]
    end
    C --> pagination
```

| Entity | HTTP method | Pagination | Bronze columns added |
|--------|-------------|------------|----------------------|
| `users` | GET | RFC5988 | `_source_entity`, `_ingest_ts` |
| `campaigns` | GET | RFC5988 | `_source_entity`, `_ingest_ts` |
| `metrics` | GET | RFC5988 | `_source_entity`, `_ingest_ts` |

#### Source 4 — Cosmos DB flow

```mermaid
flowchart TD
    COS[(Cosmos DB ecommerce)] --> FE[ForEach_CosmosCollections]
    FE --> Q["Query: SELECT * FROM c WHERE c._ts > @windowStart"]
    Q --> C[Copy_Cosmos_To_Bronze]
    C --> P[Parquet bronze/cosmos_db/]
    P --> N[01_bronze_ingest cosmos_db]
    N --> D[(bronze.cosmos_db_raw)]
```

| Collection | Database | Incremental key | Extra column |
|------------|----------|-----------------|--------------|
| `carts` | `ecommerce` | `_ts` | `_collection` |
| `wishlists` | `ecommerce` | `_ts` | `_collection` |
| `notifications` | `ecommerce` | `_ts` | `_collection` |

#### Source 5 — Event Hub / Realtime flow

```mermaid
flowchart TD
    EH[Event Hub evhns-dataflow] --> CAP[Capture to ADLS]
    CAP --> ND[landing/eventhub_capture/*.ndjson]
    ND --> C1[Copy_EventHubCapture_Seed]
    C1 --> BP[bronze/event_hub Parquet]

    ND --> STR[02_bronze_realtime_stream]
    BP --> STR
    STR --> SEED[Batch load 10 x 10k parquet seeds]
    STR --> STREAM[Structured Streaming Autoloader]
    SEED --> BRT[(bronze.rt_* x10)]
    STREAM --> BRT

    BRT --> WAIT[Wait_MicroBatch 5 min]
    WAIT --> SIL[03_silver_realtime_transform]
    SIL --> SRT[(silver.rt_* x10)]
    SRT --> GOLD[05_gold_analytics realtime_dashboard]
```

| Stage | Notebook / Activity | Input tables | Output tables |
|-------|---------------------|--------------|---------------|
| Seed copy | `Copy_EventHubCapture_Seed` | 5 NDJSON files | `bronze/event_hub/realtime_all` |
| Bronze batch | `02_bronze_realtime_stream` | 10 parquet seeds | `bronze.rt_{table}` × 10 |
| Bronze stream | `02_bronze_realtime_stream` | NDJSON autoloader | `bronze.rt_{table}` append |
| Silver | `03_silver_realtime_transform` | `bronze.rt_*` | `silver.rt_*` |
| Gold | `05_gold_analytics` | `silver.rt_*` | `gold.realtime_dashboard` |

---

### 2.7 Medallion Layer Flow

```mermaid
flowchart TB
    subgraph LANDING["Landing Zone"]
        L1[sql/*.csv]
        L2[blob/*]
        L3[rest_api/*.json]
        L4[cosmos/*.json]
        L5[realtime/batch_seed/*.parquet]
        L6[eventhub_capture/*.ndjson]
    end

    subgraph BRONZE["Bronze — Raw / Append"]
        B1[azure_sql_raw]
        B2[blob_storage_raw]
        B3[rest_api_raw]
        B4[cosmos_db_raw]
        B5[rt_customers ... rt_sessions]
    end

    subgraph SILVER["Silver — Cleansed / Conformed"]
        S1[detail_all_sources]
        S2[conformed_entities MERGE]
        S3[agg_by_region_channel]
        S4[pivot_amount_by_category]
        S5[orders_enriched]
        S6[rt_* x10]
    end

    subgraph GOLD["Gold — Analytics"]
        G1[dim_date]
        G2[dim_region]
        G3[fact_daily_kpi]
        G4[realtime_dashboard]
        G5[ml_tenant_features]
    end

    LANDING --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
```

#### Medallion layer comparison table

| Attribute | Bronze | Silver | Gold |
|-----------|--------|--------|------|
| **Purpose** | Raw ingest, audit trail | Business rules, DQ, conformed model | KPIs, BI, ML features |
| **Format** | Delta (append) | Delta (overwrite/merge) | Delta (overwrite) |
| **Schema** | Source + lineage cols | Standardized types, deduped | Star schema |
| **Partitioning** | `_source_system`, year, month | `_unified_source` | `date_key` |
| **Retention** | Long (compliance) | Medium | Curated snapshots |
| **Consumers** | Data engineers | Analytics engineers | BI, ML, dashboards |
| **Notebook(s)** | `01`, `02` | `03`, `04` | `05` |
| **ADF pipeline** | Ingest 1–5 | `PL_Medallion_Silver_Gold` (partial) | `PL_Medallion_Silver_Gold` |

#### Storage path flow table

| Layer | Path pattern | Example |
|-------|--------------|---------|
| Landing | `abfss://medallion@{acct}/landing/{source}/` | `landing/realtime/batch_seed/orders.parquet` |
| Bronze | `abfss://medallion@{acct}/bronze/{source}/{entity}/{yyyy}/{MM}/{dd}/{HH}/` | `bronze/azure_sql/dim_customer/2026/05/26/02/data.parquet` |
| Silver | `abfss://medallion@{acct}/silver/{table}/` | Managed by Delta `saveAsTable` |
| Gold | `abfss://medallion@{acct}/gold/{table}/` | Managed by Delta `saveAsTable` |
| Checkpoint | `abfss://medallion@{acct}/checkpoints/bronze/event_hub/` | Streaming offset state |

---

### 2.8 Silver & Gold Transform Flows

#### Silver batch transform flow (`04_silver_transform_all`)

```mermaid
flowchart TD
    START([Bronze tables exist]) --> U[Union all 5 sources]
    U --> F[Filter is_deleted=false]
    F --> A1[GroupBy agg_by_region_channel]
    F --> W[Window running_amount by tenant]
    F --> P[Pivot amount by category]
    F --> J[Join orders + customers]
    F --> D[Dedupe on PK]
    D --> M[Delta MERGE conformed_entities]
    D --> WRT[Write detail_all_sources]
    A1 --> OUT[(Silver tables)]
    P --> OUT
    J --> OUT
    M --> OUT
    WRT --> OUT
```

| Order | Transform | Input column(s) | Output |
|-------|-----------|-----------------|--------|
| 1 | Union | All bronze `*_raw` | `detail_all_sources` (wide) |
| 2 | Filter | `is_deleted` | Rows where `false` |
| 3 | GroupBy agg | `region_code`, `channel`, `_unified_source` | `agg_by_region_channel` |
| 4 | Window | `tenant_id`, `amount`, `event_ts` | `running_amount` column |
| 5 | Pivot | `region_code`, `category`, `amount` | `pivot_amount_by_category` |
| 6 | Join | `orders` ⋈ `customers` on `*_id` | `orders_enriched` |
| 7 | MERGE | PK `*_id` | `conformed_entities` CDC |
| 8 | Dedupe | PK | Final `detail_all_sources` |

#### Gold transform flow (`05_gold_analytics`)

```mermaid
flowchart TD
    SV[Silver detail_all_sources] --> DD[Build dim_date]
    SV --> DR[Build dim_region]
    SV --> FK[Build fact_daily_kpi]
    SRT[Silver rt_* tables] --> RD[Build realtime_dashboard]
    SV --> ML[Build ml_tenant_features]
    DD & DR & FK & RD & ML --> GLD[(Gold schema)]
```

| Gold table | Grain | Measures | Dimensions |
|------------|-------|----------|------------|
| `dim_date` | 1 row per calendar day | — | `date_key`, year, quarter, month, day_of_week |
| `dim_region` | 1 row per region | — | `region_code`, `region_name` |
| `fact_daily_kpi` | date × region × channel × category | `transaction_count`, `total_revenue`, `total_quantity`, `avg_customer_score`, `active_tenants` | `date_key`, `region_code`, `channel`, `category` |
| `realtime_dashboard` | 1 row per realtime table | `row_count`, `total_gross_revenue`, `last_processed` | `table_name` |
| `ml_tenant_features` | 1 row per `tenant_id` | `avg_amount`, `std_amount`, `total_session_minutes`, `max_score` | `tenant_id` |

---

### 2.9 Realtime Micro-Batch State Machine

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> CopySeed: TR_Tumbling_Realtime fires
    CopySeed --> BronzeBatch: Copy_EventHubCapture_Seed OK
    BronzeBatch --> Streaming: DB_Realtime_Bronze_Stream
    Streaming --> Waiting: Stream micro-batch 30s
    Waiting --> SilverTransform: Wait_MicroBatch elapsed
    SilverTransform --> Idle: DB_Realtime_Silver_MicroBatch OK
    CopySeed --> Failed: Copy error
    BronzeBatch --> Failed: Notebook error
    SilverTransform --> Failed: DQ failure
    Failed --> Idle: Alert + retry next window
```

#### Realtime 10-table processing matrix

| # | Table | Bronze Delta | Silver Delta | PK column | Join partner (silver) |
|---|-------|--------------|--------------|-----------|------------------------|
| 1 | customers | `bronze.rt_customers` | `silver.rt_customers` | `customer_id` | orders_enriched |
| 2 | orders | `bronze.rt_orders` | `silver.rt_orders` | `order_id` | customers |
| 3 | order_items | `bronze.rt_order_items` | `silver.rt_order_items` | `order_item_id` | — |
| 4 | products | `bronze.rt_products` | `silver.rt_products` | `product_id` | — |
| 5 | inventory | `bronze.rt_inventory` | `silver.rt_inventory` | `inventory_id` | — |
| 6 | payments | `bronze.rt_payments` | `silver.rt_payments` | `payment_id` | orders |
| 7 | shipments | `bronze.rt_shipments` | `silver.rt_shipments` | `shipment_id` | orders |
| 8 | returns | `bronze.rt_returns` | `silver.rt_returns` | `return_id` | orders |
| 9 | reviews | `bronze.rt_reviews` | `silver.rt_reviews` | `review_id` | products |
| 10 | sessions | `bronze.rt_sessions` | `silver.rt_sessions` | `session_id` | customers |

#### Realtime column flow (20 columns through layers)

| Col # | Column | Bronze | Silver change | Gold usage |
|-------|--------|--------|---------------|------------|
| 1 | `{entity}_id` | As-is | Dedupe key | Join keys |
| 2 | `tenant_id` | As-is | As-is | `ml_tenant_features` grain |
| 3 | `region_code` | As-is | `UPPER(TRIM)` | `dim_region`, KPI groupby |
| 4 | `category` | As-is | As-is | Pivot, KPI groupby |
| 5 | `status` | As-is | `LOWER(TRIM)` | Filters |
| 6 | `amount` | As-is | `DECIMAL(18,2)` | Revenue aggregates |
| 7 | `quantity` | As-is | As-is | `gross_revenue` calc |
| 8 | `discount_pct` | As-is | As-is | — |
| 9 | `tax_amount` | As-is | As-is | — |
| 10 | `score` | As-is | As-is | `avg_customer_score` |
| 11 | `is_premium` | As-is | As-is | ML feature |
| 12 | `is_deleted` | As-is | **Filtered out** | — |
| 13 | `channel` | As-is | As-is | KPI groupby |
| 14 | `device_type` | As-is | As-is | — |
| 15 | `referrer` | Plain text | **SHA-256 hash** → `referrer_hash` | — |
| 16 | `campaign_id` | As-is | As-is | — |
| 17 | `session_minutes` | As-is | As-is | ML feature sum |
| 18 | `latency_ms` | As-is | As-is | — |
| 19 | `event_ts` | As-is | `TIMESTAMP` | `dim_date`, window order |
| 20 | `ingest_ts` | As-is | As-is | Latency monitoring |
| + | `gross_revenue` | — | **Derived** `amount × quantity` | Dashboard revenue |
| + | `_dq_*` | — | **Added** DQ flags | Quality reports |

---

### 2.10 Trigger & Schedule Timeline

```mermaid
gantt
    title Pipeline Schedule (UTC)
    dateFormat HH:mm
    axisFormat %H:%M

    section Daily Batch
    TR_Schedule_Daily_Medallion     :02:00, 180m
    PL_Master_Orchestration         :02:00, 180m

    section Realtime 5min
    TR_Tumbling_Realtime window 1   :00:00, 15m
    TR_Tumbling_Realtime window 2   :00:05, 15m
    TR_Tumbling_Realtime window 3   :00:10, 15m
```

#### Trigger configuration table

| Trigger | Type | Frequency | Start | Pipeline | Parameters |
|---------|------|-----------|-------|----------|------------|
| `TR_Schedule_Daily_Medallion` | ScheduleTrigger | Daily | 02:00 UTC | `PL_Master_Orchestration` | `runRealtime=true`, `processingDate=today` |
| `TR_Tumbling_Realtime` | ScheduleTrigger | Every 5 min | Continuous | `PL_Ingest_Source5_EventHub_Realtime` | `microBatchIntervalMinutes=5` |

#### Pipeline execution frequency table

| Pipeline | Triggered by | Runs per day | Overlap allowed |
|----------|--------------|--------------|-----------------|
| `PL_Master_Orchestration` | Daily trigger | 1 | No |
| `PL_Ingest_Source1_AzureSql` | Master (parallel) | 1 | Yes (with 2–4) |
| `PL_Ingest_Source2_BlobStorage` | Master | 1 | Yes |
| `PL_Ingest_Source3_RestApi` | Master | 1 | Yes |
| `PL_Ingest_Source4_CosmosDb` | Master | 1 | Yes |
| `PL_Ingest_Source5_EventHub_Realtime` | Master + 5-min trigger | 1 + **288** | Yes (isolated cluster) |
| `PL_Medallion_Silver_Gold` | Master | 1 | After ingest |

---

### 2.11 Data Lineage Flow

```mermaid
flowchart LR
    subgraph SRC[Source Systems]
        SQL[dim_customer row]
    end

    subgraph ADF[ADF Copy]
        PQ[Parquet file]
    end

    subgraph BRZ[Bronze]
        DR[azure_sql_raw Delta]
    end

    subgraph SLV[Silver]
        DT[detail_all_sources]
        CE[conformed_entities]
    end

    subgraph GLD[Gold]
        KPI[fact_daily_kpi]
    end

    SQL -->|"tenant_id, amount, event_ts"| PQ
    PQ -->|"+ _source_system, _bronze_*"| DR
    DR -->|"filter, dedupe, cast"| DT
    DT -->|"MERGE on customer_id"| CE
    DT -->|"groupBy date_key"| KPI
```

#### End-to-end lineage table (example: `dim_customer`)

| Lineage step | System | Object | Key columns preserved |
|--------------|--------|--------|------------------------|
| 1 | Azure SQL | `dbo.dim_customer` | `customer_id`, `tenant_id`, `amount`, … |
| 2 | ADF Copy | `bronze/azure_sql/dim_customer/.../data.parquet` | All + `_adf_ingest_ts`, `_source_entity` |
| 3 | Databricks Bronze | `bronze.azure_sql_raw` | All + `_source_system`, `_bronze_file`, partitions |
| 4 | Databricks Silver | `silver.detail_all_sources` | Deduped, `_unified_source='azure_sql'` |
| 5 | Databricks Silver | `silver.conformed_entities` | MERGE upsert on `customer_id` |
| 6 | Databricks Silver | `silver.orders_enriched` | Joined with `rt_orders` |
| 7 | Databricks Gold | `gold.fact_daily_kpi` | Aggregated `amount` → `total_revenue` |
| 8 | Databricks Gold | `gold.ml_tenant_features` | `tenant_id` level features |

---

### 2.12 Gold Star Schema (ERD)

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_DAILY_KPI : "date_key"
    DIM_REGION ||--o{ FACT_DAILY_KPI : "region_code"
    FACT_DAILY_KPI {
        date_key DATE
        region_code STRING
        channel STRING
        category STRING
        transaction_count BIGINT
        total_revenue DECIMAL
        total_quantity BIGINT
        avg_customer_score DECIMAL
        active_tenants BIGINT
    }
    DIM_DATE {
        date_key DATE PK
        year INT
        quarter INT
        month INT
        day_of_week INT
    }
    DIM_REGION {
        region_code STRING PK
        region_name STRING
    }
    REALTIME_DASHBOARD {
        table_name STRING PK
        row_count BIGINT
        total_gross_revenue DECIMAL
        last_processed TIMESTAMP
    }
    ML_TENANT_FEATURES {
        tenant_id INT PK
        avg_amount DECIMAL
        std_amount DECIMAL
        total_session_minutes BIGINT
        max_score DECIMAL
    }
```

#### Gold schema relationship table

| From table | To table | Relationship | Join key |
|------------|----------|--------------|----------|
| `fact_daily_kpi` | `dim_date` | Many-to-one | `date_key` |
| `fact_daily_kpi` | `dim_region` | Many-to-one | `region_code` |
| `realtime_dashboard` | `silver.rt_*` | Derived aggregate | `table_name` |
| `ml_tenant_features` | `silver.detail_all_sources` | Aggregated from | `tenant_id` |
| `orders_enriched` (silver) | `rt_orders` + `rt_customers` | Enrichment | `order_id`, `customer_id` |

---

### 2.13 Complete Entity & Table Mapping

#### All source entities → bronze → silver → gold

| Source # | Source type | Source entity | Landing file | Bronze object | Silver object | Gold object |
|----------|-------------|---------------|--------------|---------------|---------------|-------------|
| 1 | Azure SQL | `dim_customer` | `sql/dim_customer.csv` | `bronze/azure_sql/dim_customer/` | `detail_all_sources`, `conformed_entities` | `fact_daily_kpi`, `ml_tenant_features` |
| 1 | Azure SQL | `fact_sales` | `sql/fact_sales.csv` | `bronze/azure_sql/fact_sales/` | `detail_all_sources` | `fact_daily_kpi` |
| 1 | Azure SQL | `dim_product` | `sql/dim_product.csv` | `bronze/azure_sql/dim_product/` | `detail_all_sources` | `fact_daily_kpi` |
| 2 | Blob | `transactions.csv` | `blob/transactions.csv` | `bronze/blob_storage/transactions_csv/` | `detail_all_sources` | `fact_daily_kpi` |
| 2 | Blob | `web_events.json` | `blob/web_events.json` | `bronze/blob_storage/web_events_json/` | `detail_all_sources` | — |
| 2 | Blob | `marketing_leads.parquet` | `blob/marketing_leads.parquet` | `bronze/blob_storage/marketing_leads_parquet/` | `detail_all_sources` | — |
| 3 | REST | `users` | `rest_api/users.json` | `bronze/rest_api/users/` | `detail_all_sources` | — |
| 3 | REST | `campaigns` | `rest_api/campaigns.json` | `bronze/rest_api/campaigns/` | `detail_all_sources` | — |
| 3 | REST | `metrics` | `rest_api/metrics.json` | `bronze/rest_api/metrics/` | `detail_all_sources` | — |
| 4 | Cosmos | `carts` | `cosmos/carts.json` | `bronze/cosmos_db/carts/` | `detail_all_sources` | — |
| 4 | Cosmos | `wishlists` | `cosmos/wishlists.json` | `bronze/cosmos_db/wishlists/` | `detail_all_sources` | — |
| 4 | Cosmos | `notifications` | `cosmos/notifications.json` | `bronze/cosmos_db/notifications/` | `detail_all_sources` | — |
| 5 | Event Hub | `customers` | `realtime/batch_seed/customers.parquet` | `bronze.rt_customers` | `silver.rt_customers` | `realtime_dashboard` |
| 5 | Event Hub | `orders` | `realtime/batch_seed/orders.parquet` | `bronze.rt_orders` | `silver.rt_orders` | `realtime_dashboard`, `orders_enriched` |
| 5 | Event Hub | `order_items` | `.../order_items.parquet` | `bronze.rt_order_items` | `silver.rt_order_items` | `realtime_dashboard` |
| 5 | Event Hub | `products` | `.../products.parquet` | `bronze.rt_products` | `silver.rt_products` | `realtime_dashboard` |
| 5 | Event Hub | `inventory` | `.../inventory.parquet` | `bronze.rt_inventory` | `silver.rt_inventory` | `realtime_dashboard` |
| 5 | Event Hub | `payments` | `.../payments.parquet` | `bronze.rt_payments` | `silver.rt_payments` | `realtime_dashboard` |
| 5 | Event Hub | `shipments` | `.../shipments.parquet` | `bronze.rt_shipments` | `silver.rt_shipments` | `realtime_dashboard` |
| 5 | Event Hub | `returns` | `.../returns.parquet` | `bronze.rt_returns` | `silver.rt_returns` | `realtime_dashboard` |
| 5 | Event Hub | `reviews` | `.../reviews.parquet` | `bronze.rt_reviews` | `silver.rt_reviews` | `realtime_dashboard` |
| 5 | Event Hub | `sessions` | `.../sessions.parquet` | `bronze.rt_sessions` | `silver.rt_sessions` | `realtime_dashboard` |

#### Unity Catalog — full table inventory

| Catalog | Schema | Table | Type | Row count (sample) |
|---------|--------|-------|------|-------------------|
| `medallion_catalog` | `bronze` | `azure_sql_raw` | Managed Delta | ~30,000 |
| `medallion_catalog` | `bronze` | `blob_storage_raw` | Managed Delta | ~25,000 |
| `medallion_catalog` | `bronze` | `rest_api_raw` | Managed Delta | ~6,000 |
| `medallion_catalog` | `bronze` | `cosmos_db_raw` | Managed Delta | ~9,000 |
| `medallion_catalog` | `bronze` | `rt_customers` … `rt_sessions` | Managed Delta | 10,000 each |
| `medallion_catalog` | `silver` | `detail_all_sources` | Managed Delta | ~200,000 |
| `medallion_catalog` | `silver` | `conformed_entities` | Managed Delta | ~150,000 |
| `medallion_catalog` | `silver` | `agg_by_region_channel` | Managed Delta | ~200 |
| `medallion_catalog` | `silver` | `pivot_amount_by_category` | Managed Delta | ~16 |
| `medallion_catalog` | `silver` | `orders_enriched` | Managed Delta | ~10,000 |
| `medallion_catalog` | `silver` | `rt_*` (×10) | Managed Delta | ~9,950 each |
| `medallion_catalog` | `gold` | `dim_date` | Managed Delta | ~30 |
| `medallion_catalog` | `gold` | `dim_region` | Managed Delta | 4 |
| `medallion_catalog` | `gold` | `fact_daily_kpi` | Managed Delta | ~500 |
| `medallion_catalog` | `gold` | `realtime_dashboard` | Managed Delta | 10 |
| `medallion_catalog` | `gold` | `ml_tenant_features` | Managed Delta | 50 |

---

### 2.14 Pipeline Activity Master Tables

#### `PL_Ingest_Source1_AzureSql` — full activity flow

| Seq | Activity | Type | Depends on | Parallelism | Output |
|-----|----------|------|------------|-------------|--------|
| 1 | `Set_IngestTimestamp` | SetVariable | — | — | `ingestTimestamp` |
| 2 | `ForEach_SqlTables` | ForEach | 1 | `batchCount=3`, non-sequential | — |
| 2a | `Copy_Sql_To_Bronze` | Copy | — (inside ForEach) | `parallelCopies=4`, DIU=8 | Parquet per table |
| 2b | `Log_Copy_Metrics` | AppendVariable | 2a | — | `rowCount` |
| 3 | `DB_Bronze_Sql_Notebook` | DatabricksNotebook | 2 | — | `bronze.azure_sql_raw` |

#### `PL_Ingest_Source2_BlobStorage` — full activity flow

| Seq | Activity | Type | Depends on | Iteration | Output |
|-----|----------|------|------------|-----------|--------|
| 1 | `ForEach_LandingFiles` | ForEach | — | 3 files | — |
| 1a | `Copy_Blob_To_Bronze` | Copy | — | per file | Parquet bronze |
| 2 | `DB_Bronze_Blob_Notebook` | DatabricksNotebook | 1 | — | `bronze.blob_storage_raw` |

#### `PL_Ingest_Source3_RestApi` — full activity flow

| Seq | Activity | Type | Depends on | Iteration | Output |
|-----|----------|------|------------|-----------|--------|
| 1 | `ForEach_RestEntities` | ForEach | — | 3 entities | — |
| 1a | `Web_Get_Entity` | WebActivity | — | per entity | HTTP response |
| 1b | `Copy_Rest_To_Bronze` | Copy | 1a | per entity | Parquet bronze |
| 2 | `DB_Bronze_Rest_Notebook` | DatabricksNotebook | 1 | — | `bronze.rest_api_raw` |

#### `PL_Ingest_Source4_CosmosDb` — full activity flow

| Seq | Activity | Type | Depends on | Iteration | Output |
|-----|----------|------|------------|-----------|--------|
| 1 | `ForEach_CosmosCollections` | ForEach | — | 3 collections | — |
| 1a | `Copy_Cosmos_To_Bronze` | Copy | — | per collection | Parquet bronze |
| 2 | `DB_Bronze_Cosmos_Notebook` | DatabricksNotebook | 1 | — | `bronze.cosmos_db_raw` |

#### `PL_Ingest_Source5_EventHub_Realtime` — full activity flow

| Seq | Activity | Type | Depends on | Duration | Output |
|-----|----------|------|------------|----------|--------|
| 1 | `Copy_EventHubCapture_Seed` | Copy | — | Up to 1 hr | `bronze/event_hub/realtime_all` |
| 2 | `DB_Realtime_Bronze_Stream` | DatabricksNotebook | 1 | Up to 2 hr | `bronze.rt_*` + stream |
| 3 | `Wait_MicroBatch` | Wait | 2 | 5 min default | — |
| 4 | `DB_Realtime_Silver_MicroBatch` | DatabricksNotebook | 3 | — | `silver.rt_*` |

#### `PL_Medallion_Silver_Gold` — full activity flow

| Seq | Activity | Type | Depends on | Notebook | Output |
|-----|----------|------|------------|----------|--------|
| 1 | `DB_Silver_Transform_All` | DatabricksNotebook | — | `04_silver_transform_all` | Silver tables |
| 2 | `DB_Gold_Analytics` | DatabricksNotebook | 1 | `05_gold_analytics` | Gold tables |
| 3 | `SP_Update_Gold_Watermark` | SqlServerStoredProcedure | 2 | — | `meta.pipeline_watermark` |

#### Pipeline dependency matrix

| Pipeline | Upstream | Downstream |
|----------|----------|------------|
| `PL_Ingest_Source1_AzureSql` | — | `PL_Master_Orchestration` → `PL_Medallion_Silver_Gold` |
| `PL_Ingest_Source2_BlobStorage` | — | Same |
| `PL_Ingest_Source3_RestApi` | — | Same |
| `PL_Ingest_Source4_CosmosDb` | — | Same |
| `PL_Ingest_Source5_EventHub_Realtime` | — | Master (optional) + self-triggered every 5 min |
| `PL_Medallion_Silver_Gold` | All ingest pipelines | — |
| `PL_Master_Orchestration` | Triggers | All child pipelines |

---

### 2.15 Column Lineage & Notebook Matrix

#### ADF → Databricks notebook invocation matrix

| ADF pipeline | Activity | Notebook path | Widgets passed |
|--------------|----------|---------------|----------------|
| `PL_Ingest_Source1_AzureSql` | `DB_Bronze_Sql_Notebook` | `/Shared/medallion/01_bronze_ingest` | `source_system=azure_sql`, `bronze_path`, `ingest_ts` |
| `PL_Ingest_Source2_BlobStorage` | `DB_Bronze_Blob_Notebook` | `/Shared/medallion/01_bronze_ingest` | `source_system=blob_storage` |
| `PL_Ingest_Source3_RestApi` | `DB_Bronze_Rest_Notebook` | `/Shared/medallion/01_bronze_ingest` | `source_system=rest_api` |
| `PL_Ingest_Source4_CosmosDb` | `DB_Bronze_Cosmos_Notebook` | `/Shared/medallion/01_bronze_ingest` | `source_system=cosmos_db` |
| `PL_Ingest_Source5` | `DB_Realtime_Bronze_Stream` | `/Shared/medallion/02_bronze_realtime_stream` | `tables`, `bronze_path`, `checkpoint_path`, `row_target`, `column_count` |
| `PL_Ingest_Source5` | `DB_Realtime_Silver_MicroBatch` | `/Shared/medallion/03_silver_realtime_transform` | `tables` |
| `PL_Medallion_Silver_Gold` | `DB_Silver_Transform_All` | `/Shared/medallion/04_silver_transform_all` | `processing_date`, `sources` |
| `PL_Medallion_Silver_Gold` | `DB_Gold_Analytics` | `/Shared/medallion/05_gold_analytics` | `processing_date` |

#### Linked service → dataset → pipeline matrix

| Linked service | Datasets using it | Pipelines using it |
|----------------|-------------------|-------------------|
| `LS_AzureKeyVault` | (referenced by connection strings) | All |
| `LS_AzureBlobStorage` | `DS_BlobLanding`, `DS_BlobBronze` | Ingest 2, 5, all bronze sinks |
| `LS_AzureSqlDatabase` | `DS_AzureSqlTable` | Ingest 1, Silver/Gold watermark |
| `LS_AzureDatabricks` | `DS_DatabricksNotebook` | All ingest + Silver/Gold |
| `LS_RestApi` | `DS_RestResource` | Ingest 3 |
| `LS_CosmosDb` | `DS_CosmosCollection` | Ingest 4 |
| `LS_EventHub` | `DS_BlobLanding` (capture path) | Ingest 5 |

#### Batch source entity detail table

| Source | Entity | PK column | Partition column | Incremental | File format |
|--------|--------|-----------|------------------|-------------|-------------|
| SQL | `dim_customer` | `customer_id` | `tenant_id` (1–50) | Full + timestamp col | Parquet |
| SQL | `fact_sales` | `fact_id` | `tenant_id` | Full + timestamp col | Parquet |
| SQL | `dim_product` | `product_id` | `tenant_id` | Full + timestamp col | Parquet |
| Blob | `transactions` | `txn_id` | — | Full file | CSV → Parquet |
| Blob | `web_events` | `evt_id` | — | Full file | JSON → Parquet |
| Blob | `marketing_leads` | `lead_id` | — | Full file | Parquet |
| REST | `users` | `user_id` | — | Pagination offset | JSON → Parquet |
| REST | `campaigns` | `campaign_id` | — | Pagination | JSON → Parquet |
| REST | `metrics` | `metric_id` | — | Pagination | JSON → Parquet |
| Cosmos | `carts` | `id` | — | `_ts` watermark | JSON → Parquet |
| Cosmos | `wishlists` | `id` | — | `_ts` | JSON → Parquet |
| Cosmos | `notifications` | `id` | — | `_ts` | JSON → Parquet |

---

## 3. Repository Structure

```
Dataflow/
├── DOCUMENTATION.md              # This file
├── README.md                     # Quick start
├── config/
│   └── parameters.json         # Azure resource placeholders
├── adf/
│   ├── factory/
│   │   ├── adf-medallion-factory.json
│   │   └── factory_export_manifest.json
│   ├── linkedServices/           # 7 JSON files
│   ├── datasets/                 # 6 JSON files
│   ├── pipelines/                # 7 JSON files
│   ├── triggers/                 # 2 JSON files
│   ├── arm/
│   │   └── azuredeploy.json
│   └── publish_config.json
├── databricks/
│   └── notebooks/
│       ├── 00_config.py
│       ├── 01_bronze_ingest.py
│       ├── 02_bronze_realtime_stream.py
│       ├── 03_silver_realtime_transform.py
│       ├── 04_silver_transform_all.py
│       └── 05_gold_analytics.py
├── data/
│   └── landing/                  # Generated sample data
├── scripts/
│   ├── generate_sample_data.py
│   ├── deploy_adf.ps1
│   ├── upload_to_storage.ps1
│   └── requirements.txt
└── sql/
    └── meta/
        └── 001_pipeline_watermark.sql
```

---

## 4. Data Sources (5)

### 4.1 Source 1 — Azure SQL Database

| Attribute | Value |
|-----------|-------|
| **Linked service** | `LS_AzureSqlDatabase` |
| **Pipeline** | `PL_Ingest_Source1_AzureSql` |
| **Entities** | `dim_customer`, `fact_sales`, `dim_product` |
| **ADF activity** | `Copy` (partitioned by `tenant_id`) + `DatabricksNotebook` |
| **Bronze path** | `abfss://medallion@{storage}/bronze/azure_sql/` |
| **Delta table** | `medallion_catalog.bronze.azure_sql_raw` |

**Ingest pattern:**
- Dynamic SQL query adds `_adf_ingest_ts` and `_source_entity`
- Parallel `ForEach` over tables (`batchCount: 3`)
- Output: Parquet in bronze folder partitioned by date/hour

---

### 4.2 Source 2 — Azure Blob Storage

| Attribute | Value |
|-----------|-------|
| **Linked service** | `LS_AzureBlobStorage` |
| **Pipeline** | `PL_Ingest_Source2_BlobStorage` |
| **Files** | `transactions.csv`, `web_events.json`, `marketing_leads.parquet` |
| **Bronze path** | `bronze/blob_storage/` |

**Ingest pattern:**
- `ForEach` over file list with format metadata
- Converts all formats to Parquet in bronze

---

### 4.3 Source 3 — REST API

| Attribute | Value |
|-----------|-------|
| **Linked service** | `LS_RestApi` |
| **Pipeline** | `PL_Ingest_Source3_RestApi` |
| **Entities** | `users`, `campaigns`, `metrics` |
| **Bronze path** | `bronze/rest_api/` |

**Ingest pattern:**
- `WebActivity` GET per entity
- `Copy` with REST pagination rules (RFC5988)
- Flattens JSON array via `collectionReference: $['data']`

---

### 4.4 Source 4 — Azure Cosmos DB

| Attribute | Value |
|-----------|-------|
| **Linked service** | `LS_CosmosDb` |
| **Pipeline** | `PL_Ingest_Source4_CosmosDb` |
| **Database** | `ecommerce` |
| **Collections** | `carts`, `wishlists`, `notifications` |
| **Bronze path** | `bronze/cosmos_db/` |

**Ingest pattern:**
- Cosmos SQL API source query with incremental `_ts` filter
- Adds `_collection` column per copy

---

### 4.5 Source 5 — Event Hub (Realtime)

| Attribute | Value |
|-----------|-------|
| **Linked service** | `LS_EventHub` (capture storage) |
| **Pipeline** | `PL_Ingest_Source5_EventHub_Realtime` |
| **Tables** | 10 (see Section 10) |
| **Bronze path** | `bronze/event_hub/` |
| **Trigger** | `TR_Tumbling_Realtime` (every 5 minutes) |

**Ingest pattern:**
1. Copy NDJSON capture files to bronze Parquet
2. Databricks structured streaming (`cloudFiles` + Autoloader)
3. Micro-batch silver transform after wait interval

---

## 5. Data Model & Schema

> **See also:** [Section 2.13 (Complete entity mapping)](#213-complete-entity--table-mapping), [Section 2.9 (Realtime column flow)](#realtime-column-flow-20-columns-through-layers)

### 5.1 Standard 20-column schema (all realtime tables)

Every realtime and most batch entities share this conformed schema:

| # | Column | Type | Description |
|---|--------|------|-------------|
| 1 | `{entity}_id` | STRING (UUID) | Primary key |
| 2 | `tenant_id` | INT | Multi-tenant partition key |
| 3 | `region_code` | STRING | US, EU, APAC, LATAM |
| 4 | `category` | STRING | A, B, C, D |
| 5 | `status` | STRING | active, pending, closed, cancelled |
| 6 | `amount` | DECIMAL | Monetary value |
| 7 | `quantity` | INT | Item count |
| 8 | `discount_pct` | DECIMAL | 0.0 – 0.5 |
| 9 | `tax_amount` | DECIMAL | Tax component |
| 10 | `score` | DECIMAL | 0 – 100 score |
| 11 | `is_premium` | BOOLEAN | Premium flag |
| 12 | `is_deleted` | BOOLEAN | Soft-delete (50 rows = true per 10k) |
| 13 | `channel` | STRING | web, mobile, store, api |
| 14 | `device_type` | STRING | ios, android, desktop, tablet |
| 15 | `referrer` | STRING | Referral source (hashed in silver) |
| 16 | `campaign_id` | STRING | Marketing campaign |
| 17 | `session_minutes` | INT | Session duration |
| 18 | `latency_ms` | INT | Event latency |
| 19 | `event_ts` | TIMESTAMP | Business event time |
| 20 | `ingest_ts` | TIMESTAMP | Landing ingest time |

### 5.2 Realtime tables (10)

| # | Table | Rows | Cols | PK column | Landing file | Bronze table | Silver table |
|---|-------|------|------|-----------|--------------|--------------|--------------|
| 1 | customers | 10,000 | 20 | `customer_id` | `realtime/batch_seed/customers.parquet` | `bronze.rt_customers` | `silver.rt_customers` |
| 2 | orders | 10,000 | 20 | `order_id` | `realtime/batch_seed/orders.parquet` | `bronze.rt_orders` | `silver.rt_orders` |
| 3 | order_items | 10,000 | 20 | `order_item_id` | `realtime/batch_seed/order_items.parquet` | `bronze.rt_order_items` | `silver.rt_order_items` |
| 4 | products | 10,000 | 20 | `product_id` | `realtime/batch_seed/products.parquet` | `bronze.rt_products` | `silver.rt_products` |
| 5 | inventory | 10,000 | 20 | `inventory_id` | `realtime/batch_seed/inventory.parquet` | `bronze.rt_inventory` | `silver.rt_inventory` |
| 6 | payments | 10,000 | 20 | `payment_id` | `realtime/batch_seed/payments.parquet` | `bronze.rt_payments` | `silver.rt_payments` |
| 7 | shipments | 10,000 | 20 | `shipment_id` | `realtime/batch_seed/shipments.parquet` | `bronze.rt_shipments` | `silver.rt_shipments` |
| 8 | returns | 10,000 | 20 | `return_id` | `realtime/batch_seed/returns.parquet` | `bronze.rt_returns` | `silver.rt_returns` |
| 9 | reviews | 10,000 | 20 | `review_id` | `realtime/batch_seed/reviews.parquet` | `bronze.rt_reviews` | `silver.rt_reviews` |
| 10 | sessions | 10,000 | 20 | `session_id` | `realtime/batch_seed/sessions.parquet` | `bronze.rt_sessions` | `silver.rt_sessions` |

#### Realtime table relationship diagram

```mermaid
flowchart LR
    customers --> orders
    orders --> order_items
    orders --> payments
    orders --> shipments
    orders --> returns
    products --> order_items
    products --> inventory
    products --> reviews
    customers --> sessions
```

### 5.3 Bronze lineage columns (added by Databricks)

| Column | Description |
|--------|-------------|
| `_source_system` | azure_sql, blob_storage, rest_api, cosmos_db, event_hub |
| `_bronze_ingest_ts` | Pipeline/notebook ingest timestamp |
| `_bronze_file` | Source file path |
| `_bronze_year` | Partition: year |
| `_bronze_month` | Partition: month |
| `_ingest_mode` | batch_seed or stream (realtime) |

---

## 6. Medallion Layers

> **See also:** [Section 2.7 (Medallion layer flow)](#27-medallion-layer-flow), [Section 2.8 (Silver & Gold flows)](#28-silver--gold-transform-flows)

### 6.1 Bronze layer

**Principles:**
- Store data as-ingested (schema-on-read)
- Append-only Delta tables
- Preserve source fidelity for audit/replay

**Storage layout:**
```
abfss://medallion@{storage}.dfs.core.windows.net/
├── landing/          # Raw files before ADF copy
├── bronze/
│   ├── azure_sql/{entity}/{yyyy}/{MM}/{dd}/{HH}/data.parquet
│   ├── blob_storage/...
│   ├── rest_api/...
│   ├── cosmos_db/...
│   └── event_hub/...
└── checkpoints/
    └── bronze/event_hub/
```

**Unity Catalog tables (bronze schema):**
```
medallion_catalog.bronze.azure_sql_raw
medallion_catalog.bronze.blob_storage_raw
medallion_catalog.bronze.rest_api_raw
medallion_catalog.bronze.cosmos_db_raw
medallion_catalog.bronze.rt_customers
medallion_catalog.bronze.rt_orders
... (rt_* for all 10 realtime tables)
```

---

### 6.2 Silver layer

**Principles:**
- Business rules applied
- Deduplication and data quality
- Conformed entities across sources

**Unity Catalog tables (silver schema):**
```
medallion_catalog.silver.detail_all_sources       # Unified batch silver
medallion_catalog.silver.conformed_entities       # CDC MERGE target
medallion_catalog.silver.agg_by_region_channel    # Aggregations
medallion_catalog.silver.pivot_amount_by_category # Pivot transform
medallion_catalog.silver.orders_enriched          # Join orders + customers
medallion_catalog.silver.rt_{table}               # Per realtime table (x10)
```

---

### 6.3 Gold layer

**Principles:**
- Star schema for BI
- Pre-aggregated KPIs
- ML feature store snapshots

**Unity Catalog tables (gold schema):**
```
medallion_catalog.gold.dim_date
medallion_catalog.gold.dim_region
medallion_catalog.gold.fact_daily_kpi
medallion_catalog.gold.realtime_dashboard
medallion_catalog.gold.ml_tenant_features
```

---

## 7. Azure Data Factory

### 7.1 Factory manifest

```json
{
  "name": "adf-medallion-factory",
  "linkedServices": [
    "LS_AzureKeyVault", "LS_AzureBlobStorage", "LS_AzureSqlDatabase",
    "LS_AzureDatabricks", "LS_RestApi", "LS_CosmosDb", "LS_EventHub"
  ],
  "pipelines": [
    "PL_Ingest_Source1_AzureSql", "PL_Ingest_Source2_BlobStorage",
    "PL_Ingest_Source3_RestApi", "PL_Ingest_Source4_CosmosDb",
    "PL_Ingest_Source5_EventHub_Realtime", "PL_Medallion_Silver_Gold",
    "PL_Master_Orchestration"
  ],
  "triggers": ["TR_Schedule_Daily_Medallion", "TR_Tumbling_Realtime"]
}
```

### 7.2 Linked services

| Name | Type | Purpose |
|------|------|---------|
| `LS_AzureKeyVault` | AzureKeyVault | Secret references |
| `LS_AzureBlobStorage` | AzureBlobStorage | Landing + medallion paths |
| `LS_AzureSqlDatabase` | AzureSqlDatabase | Source 1 + watermark SP |
| `LS_AzureDatabricks` | AzureDatabricks | Notebook activities (MSI auth) |
| `LS_RestApi` | RestService | Source 3 HTTP GET |
| `LS_CosmosDb` | CosmosDb | Source 4 NoSQL |
| `LS_EventHub` | AzureBlobStorage | Event Hub capture files |

### 7.3 Datasets

| Dataset | Parameters | Format |
|---------|------------|--------|
| `DS_BlobLanding` | folderPath, fileName | JSON |
| `DS_BlobBronze` | sourceSystem, entityName | Parquet |
| `DS_AzureSqlTable` | schemaName, tableName | AzureSqlTable |
| `DS_CosmosCollection` | collectionName | CosmosDbSqlApiCollection |
| `DS_RestResource` | relativeUrl | RestResource |
| `DS_DatabricksNotebook` | (path in activity) | DatabricksNotebook |

### 7.4 Pipelines summary

| Pipeline | Activities | Depends on |
|----------|------------|------------|
| `PL_Ingest_Source1_AzureSql` | SetVariable, ForEach→Copy, DatabricksNotebook | — |
| `PL_Ingest_Source2_BlobStorage` | ForEach→Copy, DatabricksNotebook | — |
| `PL_Ingest_Source3_RestApi` | ForEach→Web+Copy, DatabricksNotebook | — |
| `PL_Ingest_Source4_CosmosDb` | ForEach→Copy, DatabricksNotebook | — |
| `PL_Ingest_Source5_EventHub_Realtime` | Copy, DatabricksNotebook x2, Wait | — |
| `PL_Medallion_Silver_Gold` | DatabricksNotebook x2, SqlServerStoredProcedure | Bronze complete |
| `PL_Master_Orchestration` | 4 parallel ExecutePipeline, IfCondition, ExecutePipeline, Web | Trigger |

### 7.5 Triggers

| Trigger | Schedule | Pipeline |
|---------|----------|----------|
| `TR_Schedule_Daily_Medallion` | Daily 02:00 UTC | `PL_Master_Orchestration` |
| `TR_Tumbling_Realtime` | Every 5 minutes | `PL_Ingest_Source5_EventHub_Realtime` |

### 7.6 Master pipeline parameters

```json
{
  "runRealtime": true,
  "processingDate": "@{formatDateTime(utcnow(), 'yyyy-MM-dd')}"
}
```

---

## 8. Azure Databricks

### 8.1 Notebook execution order

```
00_config.py                    # Shared paths, catalog, schemas
    │
    ├── 01_bronze_ingest.py           # Called by ADF per source_system
    ├── 02_bronze_realtime_stream.py  # 10 tables + streaming
    ├── 03_silver_realtime_transform.py
    ├── 04_silver_transform_all.py    # Called by PL_Medallion_Silver_Gold
    └── 05_gold_analytics.py
```

### 8.2 Notebook widgets (parameters from ADF)

**01_bronze_ingest.py**
```python
dbutils.widgets.text("source_system", "azure_sql")
dbutils.widgets.text("bronze_path", "bronze/azure_sql")
dbutils.widgets.text("ingest_ts", "")
```

**02_bronze_realtime_stream.py**
```python
dbutils.widgets.text("tables", '["customers","orders",...]')
dbutils.widgets.text("bronze_path", "bronze/event_hub")
dbutils.widgets.text("checkpoint_path", "checkpoints/bronze/event_hub")
dbutils.widgets.text("row_target", "10000")
dbutils.widgets.text("column_count", "20")
```

**04_silver_transform_all.py**
```python
dbutils.widgets.text("processing_date", "2026-05-26")
dbutils.widgets.text("sources", "azure_sql,blob_storage,rest_api,cosmos_db,event_hub")
```

### 8.3 Storage paths (from 00_config.py)

```python
BASE = f"abfss://medallion@{STORAGE}.dfs.core.windows.net"

PATHS = {
    "landing":   f"{BASE}/landing",
    "bronze":    f"{BASE}/bronze",
    "silver":    f"{BASE}/silver",
    "gold":      f"{BASE}/gold",
    "checkpoints": f"{BASE}/checkpoints",
}
```

---

## 9. Transformations Catalog

### 9.1 Bronze transformations

| # | Transformation | Implementation |
|---|----------------|----------------|
| 1 | Raw ingest | `spark.read.parquet` + append Delta |
| 2 | Lineage metadata | `_source_system`, `_bronze_ingest_ts`, `_bronze_file` |
| 3 | Partitioning | `_bronze_year`, `_bronze_month` |
| 4 | Schema merge | `mergeSchema: true` |
| 5 | Streaming ingest | Autoloader `cloudFiles` + `foreachBatch` |

### 9.2 Silver transformations (batch — `04_silver_transform_all.py`)

| # | Transformation | Spark API |
|---|----------------|-----------|
| 1 | Union all sources | `unionByName(allowMissingColumns=True)` |
| 2 | Soft-delete filter | `filter(is_deleted == False)` |
| 3 | GroupBy aggregation | `groupBy(region, channel).agg(count, sum, avg, max)` |
| 4 | Window function | `sum(amount).over(running window by tenant)` |
| 5 | Pivot | `groupBy(region).pivot(category).sum(amount)` |
| 6 | Join enrichment | `orders JOIN customers` |
| 7 | Delta MERGE (CDC) | `whenMatchedUpdateAll / whenNotMatchedInsertAll` |
| 8 | Deduplication | `dropDuplicates` on PK |

### 9.3 Silver transformations (realtime — `03_silver_realtime_transform.py`)

| # | Transformation | Description |
|---|----------------|-------------|
| 1 | Filter deleted | Remove `is_deleted = true` |
| 2 | Type casting | `amount` → decimal, `region_code` → upper trim |
| 3 | Deduplication | `row_number()` over PK ordered by `event_ts` |
| 4 | Data quality flags | `_dq_amount_valid`, `_dq_region_valid` |
| 5 | Derived column | `gross_revenue = amount * quantity` |
| 6 | PII hashing | `sha2(referrer, 256)` → `referrer_hash` |

### 9.4 Gold transformations (`05_gold_analytics.py`)

| # | Output table | Logic |
|---|--------------|-------|
| 1 | `dim_date` | Distinct dates + year/quarter/month/day_of_week |
| 2 | `dim_region` | Distinct region codes |
| 3 | `fact_daily_kpi` | Daily revenue, quantity, scores, active tenants |
| 4 | `realtime_dashboard` | Per-table row counts and revenue totals |
| 5 | `ml_tenant_features` | avg/std amount, session totals per tenant |

---

## 10. Realtime Processing

> **See also:** [Section 2.6 (Source 5)](#source-5--event-hub--realtime-flow), [Section 2.9 (State Machine)](#29-realtime-micro-batch-state-machine), [Section 2.13 (Entity mapping)](#213-complete-entity--table-mapping)

### 10.1 Architecture

```mermaid
flowchart TB
    EH[Event Hub Namespace evhns-dataflow] -->|publish| HUB[Event Hub realtime-orders]
    HUB -->|capture enabled| CAP[ADLS Capture Container]
    CAP --> LND[landing/eventhub_capture/*.ndjson]
    LND --> ADF[ADF PL_Ingest_Source5]
    ADF --> BRZ[Bronze rt_* Delta x10 tables]
    BRZ --> SIL[Silver rt_* Delta x10 tables]
    SIL --> GLD[gold.realtime_dashboard]
```

#### Realtime vs batch comparison table

| Dimension | Batch (Sources 1–4) | Realtime (Source 5) |
|-----------|---------------------|---------------------|
| Trigger | Daily 02:00 UTC | Every 5 minutes |
| Latency | Hours | 5–15 minutes |
| Tables | 12 entities (3+3+3+3) | 10 streaming tables |
| Rows per table | 10,000 (sample) | 10,000 + continuous append |
| Columns | 20 standard | 20 standard |
| Bronze write | ADF Copy → Notebook | Copy + Autoloader stream |
| Silver write | `04_silver_transform_all` | `03_silver_realtime_transform` |
| Gold write | `05_gold_analytics` (daily) | `realtime_dashboard` (per micro-batch) |

### 10.2 Micro-batch schedule

| Step | Duration | Activity |
|------|----------|----------|
| Stream trigger | 30 seconds | `processingTime` in notebook |
| ADF wait | 5 minutes | `Wait` activity |
| Silver transform | ~minutes | `03_silver_realtime_transform` |

### 10.3 Event Hub NDJSON format (sample)

```json
{"rt_id":"uuid","tenant_id":12,"region_code":"US","amount":123.45,"table_name":"customers","partition_id":7,"event_ts":"2026-05-26T04:00:00Z"}
```

---

## 11. Sample Data Generation

### 11.1 Run command

```powershell
cd c:\Users\Admin\Dataflow
pip install -r scripts\requirements.txt
python scripts\generate_sample_data.py --output data\landing
```

### 11.2 Output structure

```
data/landing/
├── generation_summary.json
├── realtime/batch_seed/
│   ├── manifest.json
│   ├── customers.parquet      (10,000 rows × 20 cols)
│   ├── orders.parquet
│   └── ... (8 more tables)
├── blob/
│   ├── transactions.csv
│   ├── web_events.json
│   └── marketing_leads.parquet
├── rest_api/
│   ├── users.json
│   ├── campaigns.json
│   └── metrics.json
├── cosmos/
│   ├── carts.json
│   ├── wishlists.json
│   └── notifications.json
├── sql/
│   ├── dim_customer.csv + .ddl.sql
│   ├── fact_sales.csv + .ddl.sql
│   └── dim_product.csv + .ddl.sql
└── eventhub_capture/
    ├── customers.ndjson
    ├── orders.ndjson
    └── ... (5 streams)
```

### 11.3 Generation summary (example)

```json
{
  "sources": 5,
  "source_types": ["azure_sql", "blob_storage", "rest_api", "cosmos_db", "event_hub"],
  "realtime_tables": 10,
  "rows_per_table": 10000,
  "columns_per_table": 20,
  "generated_at": "2026-05-26T04:46:47.021543Z"
}
```

---

## 12. Configuration & Secrets

### 12.1 `config/parameters.json`

```json
{
  "factoryName": "adf-medallion-factory",
  "resourceGroup": "rg-dataflow-medallion",
  "storageAccount": "stdataflowmedallion",
  "databricksWorkspaceUrl": "https://adb-<workspace-id>.azuredatabricks.net",
  "databricksClusterId": "<CLUSTER_ID>",
  "keyVaultName": "kv-dataflow-medallion"
}
```

### 12.2 Key Vault secrets (required)

| Secret name | Used by |
|-------------|---------|
| `StorageConnectionString` | LS_AzureBlobStorage |
| `SqlConnectionString` | LS_AzureSqlDatabase |
| `CosmosConnectionString` | LS_CosmosDb |
| `EventHubCaptureStorageConnectionString` | LS_EventHub |

### 12.3 SQL metadata (watermark)

```sql
-- sql/meta/001_pipeline_watermark.sql
EXEC meta.usp_update_pipeline_watermark
    @pipeline_name   = 'PL_Medallion_Silver_Gold',
    @last_success_ts = '2026-05-26T02:00:00';
```

---

## 13. Deployment Guide

### 13.1 Prerequisites

- Azure subscription with Contributor access
- Resource group: `rg-dataflow-medallion`
- ADLS Gen2 storage account with container `medallion`
- Azure Databricks workspace (Unity Catalog enabled)
- Azure Data Factory instance
- Azure Key Vault

### 13.2 Step-by-step

#### Step 1 — Generate sample data
```powershell
python scripts\generate_sample_data.py --output data\landing
```

#### Step 2 — Upload to ADLS
```powershell
.\scripts\upload_to_storage.ps1 -StorageAccount stdataflowmedallion
```

#### Step 3 — Deploy SQL metadata
```sql
-- Run against source_operational database
-- File: sql/meta/001_pipeline_watermark.sql
```

#### Step 4 — Import ADF artifacts

**Option A — ADF Studio UI**
1. Open ADF Studio → Author
2. Import linked services from `adf/linkedServices/`
3. Import datasets from `adf/datasets/`
4. Import pipelines from `adf/pipelines/`
5. Import triggers from `adf/triggers/`
6. Publish factory

**Option B — PowerShell**
```powershell
.\scripts\deploy_adf.ps1 `
  -ResourceGroup rg-dataflow-medallion `
  -FactoryName adf-medallion-factory
```

#### Step 5 — Upload Databricks notebooks
Upload all files from `databricks/notebooks/` to:
```
/Shared/medallion/
```

#### Step 6 — Grant permissions
- ADF Managed Identity → Storage Blob Data Contributor
- ADF Managed Identity → Key Vault Secrets User
- Databricks → Storage Blob Data Contributor on medallion container

#### Step 7 — Trigger pipeline
```powershell
# Via Azure CLI
az datafactory pipeline create-run `
  --factory-name adf-medallion-factory `
  --resource-group rg-dataflow-medallion `
  --name PL_Master_Orchestration `
  --parameters runRealtime=true
```

---

## 14. Operations & Monitoring

### 14.1 ADF monitoring

| Monitor | Location |
|---------|----------|
| Pipeline runs | ADF Studio → Monitor → Pipeline runs |
| Activity details | Click run → Activity runs |
| Trigger history | Monitor → Trigger runs |
| Alerts | Azure Monitor → Metric alerts on FailedRuns |

### 14.2 Databricks monitoring

```sql
-- Check bronze row counts
SELECT _source_system, COUNT(*) 
FROM medallion_catalog.bronze.azure_sql_raw 
GROUP BY 1;

-- Check silver DQ failures
SELECT COUNT(*) 
FROM medallion_catalog.silver.rt_orders 
WHERE _dq_amount_valid = false;

-- Gold KPI snapshot
SELECT * FROM medallion_catalog.gold.fact_daily_kpi 
ORDER BY date_key DESC LIMIT 10;
```

### 14.3 Watermark query

```sql
SELECT * FROM meta.pipeline_watermark
ORDER BY updated_at DESC;
```

---

## 15. Pipeline JSON Reference

### 15.1 File locations

| Artifact | Path |
|----------|------|
| Master orchestration | `adf/pipelines/PL_Master_Orchestration.json` |
| SQL ingest | `adf/pipelines/PL_Ingest_Source1_AzureSql.json` |
| Blob ingest | `adf/pipelines/PL_Ingest_Source2_BlobStorage.json` |
| REST ingest | `adf/pipelines/PL_Ingest_Source3_RestApi.json` |
| Cosmos ingest | `adf/pipelines/PL_Ingest_Source4_CosmosDb.json` |
| Realtime ingest | `adf/pipelines/PL_Ingest_Source5_EventHub_Realtime.json` |
| Silver/Gold | `adf/pipelines/PL_Medallion_Silver_Gold.json` |

### 15.2 Example: SQL Copy activity (excerpt)

```json
{
  "name": "Copy_Sql_To_Bronze",
  "type": "Copy",
  "typeProperties": {
    "source": {
      "type": "AzureSqlSource",
      "sqlReaderQuery": "SELECT *, '@{utcnow()}' AS _adf_ingest_ts FROM dbo.{table}",
      "partitionOption": "DynamicRange",
      "partitionSettings": {
        "partitionColumnName": "tenant_id",
        "partitionLowerBound": "1",
        "partitionUpperBound": "50"
      }
    },
    "sink": {
      "type": "ParquetSink",
      "storeSettings": { "type": "AzureBlobStorageWriteSettings" }
    },
    "parallelCopies": 4,
    "dataIntegrationUnits": 8
  }
}
```

### 15.3 Example: Databricks notebook activity (excerpt)

```json
{
  "name": "DB_Silver_Transform_All",
  "type": "DatabricksNotebook",
  "typeProperties": {
    "notebookPath": "/Shared/medallion/04_silver_transform_all",
    "baseParameters": {
      "processing_date": "@pipeline().parameters.processingDate",
      "sources": "azure_sql,blob_storage,rest_api,cosmos_db,event_hub"
    }
  },
  "linkedServiceName": {
    "referenceName": "LS_AzureDatabricks",
    "type": "LinkedServiceReference"
  }
}
```

---

## 16. Troubleshooting

| Issue | Cause | Resolution |
|-------|-------|------------|
| Copy fails on SQL | Firewall / connection string | Add ADF IR IP to SQL firewall; verify Key Vault secret |
| Databricks notebook not found | Wrong path | Upload to `/Shared/medallion/` exactly |
| Bronze table empty | Landing path mismatch | Verify `abfss://medallion@.../bronze/{source}/` has parquet files |
| Streaming query fails | No capture files | Run `generate_sample_data.py`; upload `eventhub_capture/` |
| MERGE fails | PK column mismatch | Check `{entity}_id` exists in silver DataFrame |
| Trigger not firing | Trigger stopped | Start trigger in ADF Studio → Triggers |
| 403 on ADLS | Missing RBAC | Grant Storage Blob Data Contributor to ADF MSI and Databricks SP |

---

## 17. Design Decisions & Rationale

This section documents **architectural choices** so future maintainers understand trade-offs.

### 17.1 Decision log

| ID | Decision | Alternatives considered | Rationale | Status |
|----|----------|----------------------|-----------|--------|
| ADR-01 | Medallion 3-layer | Single-layer lake; Kimball DW only | Progressive quality, replay from bronze | Accepted |
| ADR-02 | ADF orchestration + Databricks transform | Synapse pipelines only; pure ADF Mapping Data Flows | Complex transforms need Spark; ADF best for orchestration | Accepted |
| ADR-03 | Delta Lake format | Plain Parquet; Iceberg | Native Databricks, MERGE, ACID | Accepted |
| ADR-04 | Unity Catalog | Hive metastore only | Central RBAC, audit | Accepted |
| ADR-05 | 5 heterogeneous sources | Single source demo | Demonstrates real integration patterns | Accepted |
| ADR-06 | Event Hub capture → Autoloader | Direct Event Hub connector in Spark only | ADF visibility + checkpoint path | Accepted |
| ADR-07 | Parallel ingest (sources 1–4) | Sequential | Reduce master pipeline duration | Accepted |
| ADR-08 | Key Vault for secrets | Hardcoded connection strings | Security baseline | Accepted |
| ADR-09 | Parameterized datasets | Hardcoded paths per pipeline | Reuse, easier promotion dev→prod | Accepted |
| ADR-10 | Sample data generator (Python) | Manual CSV upload | Repeatable demo at 10k×20×10 scale | Accepted |

### 17.2 Why five sources?

Each source teaches a **different integration pattern** used in enterprise Azure estates:

| Source | Pattern taught | Industry frequency |
|--------|----------------|-------------------|
| Azure SQL | Relational CDC / incremental | Very high |
| Blob | File-based batch (CSV/JSON) | Very high |
| REST API | SaaS / microservice extraction | High |
| Cosmos DB | NoSQL document store | Medium |
| Event Hub | Streaming / IoT / clickstream | High |

### 17.3 Orchestration dependency theory

```mermaid
flowchart TD
    subgraph Critical["Critical path (longest)"]
        I1[Ingest 1-4 parallel] --> I5[Ingest 5 optional]
        I5 --> SG[Silver/Gold]
    end
    subgraph NonCritical["Non-critical path"]
        WEB[Webhook notify]
    end
    SG --> WEB
```

**Note:** Wall-clock time ≈ max(ingest1..4) + ingest5 + silver + gold, not sum of all ingests.

---

## 18. Non-Functional Requirements

### 18.1 NFR matrix

| ID | Category | Requirement | Target | Measurement |
|----|----------|-------------|--------|-------------|
| NFR-01 | Availability | ADF factory available | 99.9% | Azure SLA |
| NFR-02 | RPO (batch) | Max data loss on failure | 24 hours | Replay bronze from last good run |
| NFR-03 | RTO (batch) | Recovery time | &lt; 4 hours | Re-run master pipeline |
| NFR-04 | Latency (realtime) | Dashboard freshness | ≤ 5 min | Trigger interval |
| NFR-05 | Throughput | Sample realtime load | 100k rows/run | Generator + manifest |
| NFR-06 | Scalability | SQL copy parallelism | 4 parallel copies, DIU 8 | Copy activity settings |
| NFR-07 | Maintainability | Pipelines as JSON in Git | 100% artifacts in repo | This repository |
| NFR-08 | Observability | Pipeline run history | 90 days | ADF Monitor |
| NFR-09 | Security | Secrets not in code | 0 plaintext passwords | Key Vault only |

### 18.2 SLA flow (operational theory)

```mermaid
flowchart LR
    T0[02:00 Trigger] --> T1[Ingest complete by 03:00]
    T1 --> T2[Silver/Gold by 04:00]
    T2 --> T3[BI dashboards refreshed]
    T3 --> SLA[SLA met]
```

---

## 19. Security, Governance & Compliance

### 19.1 Security architecture

```mermaid
flowchart TB
    subgraph Identity
        MSI_ADF[ADF System-assigned MSI]
        MSI_DBX[Databricks SP / MSI]
        KV[Azure Key Vault]
    end
    subgraph Data
        ADLS[ADLS Gen2 medallion]
        SQL[(Azure SQL meta)]
    end
    MSI_ADF -->|Secrets User| KV
    MSI_ADF -->|Blob Data Contributor| ADLS
    MSI_DBX -->|Blob Data Contributor| ADLS
    MSI_ADF -->|SQL access| SQL
```

### 19.2 Security controls table

| Control | Implementation | Notes |
|---------|----------------|-------|
| Authentication | Azure AD, MSI for ADF→Storage | No shared keys in pipelines |
| Secret storage | Key Vault references in linked services | Rotate secrets in KV |
| Network | Optional: Private Link to ADLS/SQL (out of scope) | Production hardening |
| Encryption at rest | ADLS SSE | Default Microsoft-managed keys |
| Encryption in transit | TLS 1.2+ | All Azure services |
| PII | `referrer` hashed in silver | Extend to other PII columns |
| Least privilege | Scoped RBAC per service | Separate dev/prod SPs in prod |

### 19.3 Governance artifacts

| Artifact | Location | Purpose |
|----------|----------|---------|
| Unity Catalog | `medallion_catalog` | Table ACLs, discovery |
| Lineage columns | Bronze tables | Source file, ingest time |
| Watermark table | `meta.pipeline_watermark` | Operational audit |
| ADF annotations | Pipeline JSON `annotations` | Source tags in factory |

---

## 20. Cost, Performance & Scaling

### 20.1 Cost drivers

| Component | Cost driver | Optimization in project |
|-----------|-------------|----------------------|
| ADF | DIU × duration × Copy activities | `parallelCopies: 4`, partitioned SQL |
| Databricks | DBU × cluster uptime | Job clusters / terminate after notebook |
| ADLS | Storage GB + transactions | Parquet compression, lifecycle policies |
| Event Hub | Throughput units + capture storage | Capture to cool tier after N days |

### 20.2 Performance tuning notes

| Layer | Knob | Current value | Scale-up option |
|-------|------|---------------|-----------------|
| ADF Copy | `dataIntegrationUnits` | 8 | Increase to 32 for large SQL |
| ADF Copy | `parallelCopies` | 4 | Match source partition count |
| Spark | Cluster workers | Cluster config | Auto-scaling job cluster |
| Delta | Partition columns | `_bronze_year`, `_bronze_month` | Add `tenant_id` for prune |
| Streaming | `processingTime` | 30 seconds | Reduce for lower latency |

### 20.3 Scale-out path (theory)

```mermaid
flowchart LR
    P1[Current: 100k realtime rows] --> P2[1M rows: bigger cluster]
    P2 --> P3[1B rows: dedicated streaming job]
    P3 --> P4[Multi-region: geo-replicated EH]
```

---

## 21. Extended Flow Diagrams

### 21.1 C4 Context diagram (system context)

```mermaid
flowchart TB
    subgraph External
        USERS[Business Users]
        OPS[Operations Team]
    end
    subgraph DataflowPlatform["Dataflow Medallion Platform"]
        ADF[Azure Data Factory]
        ADB[Azure Databricks]
        ADLS[ADLS Gen2]
    end
    subgraph Sources
        SQL[(Azure SQL)]
        BLOB[Blob Landing]
        API[REST API]
        COSMOS[(Cosmos DB)]
        EH[Event Hub]
    end
    SQL & BLOB & API & COSMOS & EH --> ADF
    ADF --> ADLS
    ADF --> ADB
    ADB --> ADLS
    ADLS --> USERS
    ADB --> USERS
    ADF --> OPS
```

### 21.2 C4 Container diagram

```mermaid
flowchart TB
    subgraph Factory["adf-medallion-factory"]
        P_MASTER[PL_Master_Orchestration]
        P_ING[Ingest Pipelines x5]
        P_SG[PL_Medallion_Silver_Gold]
        TR1[Daily Trigger]
        TR2[5min Trigger]
    end
    subgraph Workspace["Databricks Workspace"]
        NB_BR[Bronze notebooks]
        NB_SV[Silver notebooks]
        NB_GL[Gold notebook]
    end
    subgraph Storage["stdataflowmedallion"]
        C[(medallion container)]
    end
    TR1 --> P_MASTER
    TR2 --> P_ING
    P_MASTER --> P_ING
    P_MASTER --> P_SG
    P_ING --> C
    P_SG --> NB_SV
    P_SG --> NB_GL
    P_ING --> NB_BR
    NB_BR & NB_SV & NB_GL --> C
```

### 21.3 Copy activity internal flow (theory)

```mermaid
sequenceDiagram
    participant ADF as ADF Copy Activity
    participant IR as Integration Runtime
    participant SRC as Source
    participant SNK as ADLS Sink

    ADF->>IR: Dispatch Copy job
    IR->>SRC: Read partition 1..N
    SRC-->>IR: Data pages
    IR->>IR: Format conversion
    IR->>SNK: Write Parquet parts
    SNK-->>IR: Ack
    IR-->>ADF: rowsCopied, duration
```

### 21.4 Databricks notebook chain (full)

```mermaid
flowchart TD
    START([ADF triggers pipeline]) --> C{Which pipeline?}

    C -->|Ingest 1-4| N01[01_bronze_ingest]
    C -->|Ingest 5| N02[02_bronze_realtime_stream]
    C -->|After ingest 5 wait| N03[03_silver_realtime_transform]
    C -->|Silver/Gold| N04[04_silver_transform_all]
    N04 --> N05[05_gold_analytics]

    N00[00_config] -.->|%run| N01
    N00 -.-> N02
    N00 -.-> N03
    N00 -.-> N04
    N00 -.-> N05

    N01 --> TB1[(bronze.*_raw)]
    N02 --> TB2[(bronze.rt_*)]
    N03 --> TB3[(silver.rt_*)]
    N04 --> TB4[(silver.*)]
    N05 --> TB5[(gold.*)]
```

### 21.5 Failure & retry flow

```mermaid
flowchart TD
    A[Activity starts] --> B{Success?}
    B -->|Yes| C[Next activity]
    B -->|No| D{Retries left?}
    D -->|Yes| E[Wait retryInterval]
    E --> A
    D -->|No| F[Pipeline failed]
    F --> G[ADF Monitor alert]
    G --> H{Replay from bronze?}
    H -->|Yes| I[Fix upstream + re-run]
    H -->|No| J[Incident ticket]
```

### 21.6 Data promotion flow (dev → test → prod)

```mermaid
flowchart LR
    DEV[Dev factory + workspace] -->|ARM export / Git| GIT[Git repo Dataflow/]
    GIT --> TEST[Test factory]
    TEST --> PROD[Prod factory]
    subgraph Params
        P1[config/parameters.json]
    end
    P1 --> DEV
    P1 --> TEST
    P1 --> PROD
```

### 21.7 Power BI consumption flow (theoretical)

```mermaid
flowchart LR
    GOLD[gold.fact_daily_kpi] --> PBI[Power BI Dataset]
    GOLD2[gold.realtime_dashboard] --> PBI
    PBI --> DASH[Executive Dashboard]
    PBI --> REP[Operational Report]
```

---

## 22. Component Notes & Deep Reference

### 22.1 Azure Data Factory — extended notes

| Topic | Detail |
|-------|--------|
| **Factory name** | `adf-medallion-factory` |
| **Publish branch** | `adf_publish` per `publish_config.json` |
| **ForEach concurrency** | SQL tables: `batchCount: 3`, `isSequential: false` |
| **Copy timeout** | SQL: 30 hours; REST Web: 10 min |
| **Expression language** | `@pipeline()`, `@item()`, `@utcnow()`, `@concat()` |
| **Child pipeline** | `ExecutePipeline` with `waitOnCompletion: true` blocks parent |

**Important:** `If_RunRealtime` uses `dependencyConditions: ["Succeeded", "Skipped"]` on downstream so Silver/Gold runs when realtime branch is skipped.

### 22.2 Databricks notebooks — line-by-line responsibility

| Notebook | Lines of logic (approx) | Primary outputs |
|----------|-------------------------|-----------------|
| `00_config.py` | Catalog/schema creation, PATHS dict | Shared config |
| `01_bronze_ingest.py` | Read parquet glob, add lineage, append Delta | `{source}_raw` |
| `02_bronze_realtime_stream.py` | 10× seed load + streaming foreachBatch | `rt_*` bronze |
| `03_silver_realtime_transform.py` | Per-table function: filter, cast, dedupe, DQ | `rt_*` silver |
| `04_silver_transform_all.py` | Union, agg, window, pivot, join, MERGE | 5+ silver tables |
| `05_gold_analytics.py` | Dimensions, facts, dashboard, ML features | 5 gold tables |

### 22.3 Sample data generator — theory

| Function | Output | Rows |
|----------|--------|------|
| `generate_realtime_tables` | 10 parquet files | 10,000 each |
| `generate_blob_sources` | CSV, JSON, Parquet | 10,000 / 5,000 / 10,000 |
| `generate_rest_api_mock` | 3 JSON payloads | 2,000 records each in payload |
| `generate_cosmos_json` | 3 JSON arrays | 3,000 docs each |
| `generate_sql_scripts` | CSV + DDL | 10,000 each |
| `generate_event_hub_ndjson` | 5 NDJSON files | 10,000 lines each |

**Seed `42`:** Ensures reproducible demo data across runs.

### 22.4 SQL watermark — extended notes

The stored procedure `meta.usp_update_pipeline_watermark` supports **incremental orchestration metadata**:

| Column | Use |
|--------|-----|
| `pipeline_name` | Unique per pipeline |
| `last_success_ts` | Last successful gold run |
| `rows_processed` | Optional metric from activity output |
| `updated_at` | Audit |

Future enhancement: drive incremental SQL extracts from `last_success_ts`.

### 22.5 File path reference (every ADF JSON)

| File | Purpose |
|------|---------|
| `PL_Master_Orchestration.json` | Top-level DAG |
| `PL_Medallion_Silver_Gold.json` | Transform + watermark |
| `PL_Ingest_Source1_AzureSql.json` | SQL → bronze |
| `PL_Ingest_Source2_BlobStorage.json` | Files → bronze |
| `PL_Ingest_Source3_RestApi.json` | REST → bronze |
| `PL_Ingest_Source4_CosmosDb.json` | Cosmos → bronze |
| `PL_Ingest_Source5_EventHub_Realtime.json` | Stream path |
| `TR_Schedule_Daily_Medallion.json` | Daily 02:00 UTC |
| `TR_Tumbling_Realtime.json` | Every 5 minutes |

---

## 23. Glossary, FAQ & Study Notes

### 23.1 Glossary

| Term | Definition |
|------|------------|
| **ADF** | Azure Data Factory — cloud ETL/orchestration service |
| **ADLS Gen2** | Azure Data Lake Storage Gen2 — hierarchical blob storage |
| **Autoloader** | Databricks `cloudFiles` streaming source with schema inference |
| **Bronze** | Raw ingest layer in medallion architecture |
| **Capture** | Event Hub feature writing events to storage |
| **CDC** | Change Data Capture — tracking inserts/updates/deletes |
| **Delta Lake** | ACID table format over Parquet |
| **DIU** | Data Integration Unit — ADF Copy throughput measure |
| **ELT** | Extract-Load-Transform |
| **Event Hub** | Azure streaming ingestion service |
| **Foreach** | ADF activity looping over array |
| **Gold** | Curated analytics layer |
| **Lakehouse** | Lake storage + warehouse capabilities |
| **Medallion** | Bronze/Silver/Gold layering pattern |
| **MERGE** | Delta upsert (match + update/insert) |
| **MSI** | Managed Service Identity |
| **NDJSON** | Newline-delimited JSON |
| **RPO** | Recovery Point Objective — max acceptable data loss |
| **RTO** | Recovery Time Objective — max acceptable downtime |
| **Silver** | Cleansed/conformed layer |
| **Unity Catalog** | Databricks unified governance layer |
| **Watermark** | High-water mark for incremental loads |

### 23.2 FAQ

**Q: Why both ADF Copy and Databricks for bronze?**  
A: ADF efficiently moves data from sources to ADLS; Databricks registers consistent Delta tables with lineage for downstream Spark.

**Q: Can I run realtime without daily batch?**  
A: Yes — `TR_Tumbling_Realtime` runs Source 5 independently. Gold dashboard updates; full `fact_daily_kpi` still needs daily silver/gold.

**Q: What happens if one of four parallel ingests fails?**  
A: Master uses `Completed` dependency — failed runs still unblock `If_RunRealtime` but mark pipeline outcome failed; fix source and re-run.

**Q: How do I add a sixth source?**  
A: Create `PL_Ingest_Source6_*`, linked service/datasets, bronze notebook call, add to `04_silver` sources list and master parallel branch.

**Q: Is 10,000 rows enough for performance testing?**  
A: It's a functional demo scale. Load testing requires 10×–1000× data and larger clusters.

### 23.3 Study notes (exam-style)

1. **Medallion** = progressive trust: raw → clean → business-ready.  
2. **ELT** defers transform to Spark after cheap bulk load.  
3. **Delta MERGE** implements idempotent CDC in silver.  
4. **Lambda architecture** = batch + speed layers merge at serving (gold).  
5. **Event Hub capture** decouples stream producers from lake consumers.  
6. **Unity Catalog** separates storage path from table ACLs.  
7. **ADF ExecutePipeline** enables modular, reusable orchestration.  
8. **Partitioning** on `tenant_id` speeds SQL Copy and later pruning.  
9. **DQ flags** in silver avoid silent bad data in gold.  
10. **Watermarks** operationalize incremental batch patterns.

### 23.4 Quick reference — one-page flow summary

```
[SOURCES] → [ADF INGEST 1-5] → [BRONZE Delta]
    → [DATABRICKS SILVER: dedupe, DQ, join, MERGE]
        → [DATABRICKS GOLD: dims, facts, dashboard, ML]
            → [BI / ML consumers]

Realtime loop (every 5 min):
  Event Hub → capture → ADF → bronze stream → silver rt → gold dashboard
```

---

## Appendix A — Import order

```
1. LS_AzureKeyVault
2. LS_AzureBlobStorage, LS_AzureSqlDatabase, LS_AzureDatabricks, LS_RestApi, LS_CosmosDb, LS_EventHub
3. All datasets
4. Ingest pipelines (Source 1–5)
5. PL_Medallion_Silver_Gold
6. PL_Master_Orchestration
7. Triggers (publish last)
```

## Appendix B — Placeholders to replace before production

| Placeholder | File(s) |
|-------------|---------|
| `<YOUR_SUBSCRIPTION_ID>` | config/parameters.json |
| `<CLUSTER_ID>` | adf/linkedServices/LS_AzureDatabricks.json |
| `adb-<workspace-id>` | LS_AzureDatabricks.json |
| `api.example.com` | LS_RestApi.json, PL_Ingest_Source3_RestApi.json |
| `kv-dataflow-medallion` | LS_AzureKeyVault.json |
| `hooks.example.com` | PL_Master_Orchestration.json |

---

## Appendix C — Complete transformation matrix (all layers)

| # | Transform | Layer | Notebook / Activity | Input | Output |
|---|-----------|-------|---------------------|-------|--------|
| 1 | Extract SQL | Ingest | `Copy_Sql_To_Bronze` | Azure SQL | Bronze Parquet |
| 2 | Extract Blob | Ingest | `Copy_Blob_To_Bronze` | CSV/JSON/Parquet | Bronze Parquet |
| 3 | Extract REST | Ingest | `Copy_Rest_To_Bronze` | HTTP JSON | Bronze Parquet |
| 4 | Extract Cosmos | Ingest | `Copy_Cosmos_To_Bronze` | Cosmos docs | Bronze Parquet |
| 5 | Extract EH capture | Ingest | `Copy_EventHubCapture_Seed` | NDJSON | Bronze Parquet |
| 6 | Register bronze batch | Bronze | `01_bronze_ingest` | Parquet files | `*_raw` Delta |
| 7 | Stream bronze | Bronze | `02_bronze_realtime_stream` | NDJSON + seed | `rt_*` Delta |
| 8 | Filter deleted | Silver | `03`, `04` | Bronze | Silver |
| 9 | Cast types | Silver | `03` | Bronze | Silver |
| 10 | Dedupe by PK | Silver | `03` | Bronze | Silver |
| 11 | DQ flags | Silver | `03` | Bronze | Silver |
| 12 | Hash PII | Silver | `03` | `referrer` | `referrer_hash` |
| 13 | Union sources | Silver | `04` | 5 bronze raw | `detail_all_sources` |
| 14 | GroupBy agg | Silver | `04` | Unified | `agg_by_region_channel` |
| 15 | Window sum | Silver | `04` | Unified | `running_amount` |
| 16 | Pivot | Silver | `04` | Unified | `pivot_amount_by_category` |
| 17 | Join orders/customers | Silver | `04` | rt_orders, rt_customers | `orders_enriched` |
| 18 | Delta MERGE | Silver | `04` | Unified | `conformed_entities` |
| 19 | Build dim_date | Gold | `05` | Silver | `dim_date` |
| 20 | Build dim_region | Gold | `05` | Silver | `dim_region` |
| 21 | Build fact_daily_kpi | Gold | `05` | Silver | `fact_daily_kpi` |
| 22 | Build realtime_dashboard | Gold | `05` | Silver rt | `realtime_dashboard` |
| 23 | Build ml_tenant_features | Gold | `05` | Silver | `ml_tenant_features` |
| 24 | Update watermark | Metadata | `SP_Update_Gold_Watermark` | Run timestamp | SQL meta table |

## Appendix D — Azure resource naming convention

| Resource type | Name in project | Purpose |
|---------------|-----------------|---------|
| Resource group | `rg-dataflow-medallion` | Contains all assets |
| Data Factory | `adf-medallion-factory` | Orchestration |
| Storage account | `stdataflowmedallion` | ADLS medallion container |
| Key Vault | `kv-dataflow-medallion` | Secrets |
| SQL Server | `sql-dataflow.database.windows.net` | Source + metadata DB |
| Cosmos account | `cosmos-dataflow` | Source 4 |
| Event Hub namespace | `evhns-dataflow` | Source 5 |
| Event Hub | `realtime-orders` | Stream name |
| Databricks workspace | `dbw-dataflow-medallion` | Transform compute |
| Unity Catalog | `medallion_catalog` | Table governance |

## Appendix E — Revision history

| Version | Date | Changes |
|---------|------|---------|
| 1.0.0 | 2026-05-26 | Initial platform + ADF + notebooks |
| 1.5.0 | 2026-05-26 | Flow diagrams 2.4–2.15, master tables |
| 2.0.0 | 2026-05-26 | Theory (1A), project deep dive (1B), sections 17–23, appendices C–E |

---

*End of documentation — Dataflow Medallion Platform v2.0.0*
