# Atlas Data Platform — Architecture

## 1. Overview

Atlas Data Platform is a multi-tenant data engineering system integrated with Atlas AI.

Its responsibility is to ingest raw data, preserve it in a data lake, transform it into analytical datasets, and expose trusted data to downstream consumers.

The architecture follows a layered approach:

```text
Sources → Ingestion → Bronze → Silver → Gold → Warehouse → Atlas AI
```

## 2. High-Level Architecture

```mermaid
flowchart TB
    subgraph Sources
        A["CSV / JSON"]
        B["REST APIs"]
        C["PostgreSQL"]
        D["Documents"]
    end

    subgraph Ingestion
        E["Python Ingestion"]
        F["Schema Handling"]
        G["Checksum / Idempotency"]
    end

    subgraph Storage
        H["S3-Compatible Object Storage"]
        I["Bronze Parquet"]
    end

    subgraph Metadata
        J["PostgreSQL"]
        K["Ingestion Manifest"]
    end

    subgraph Processing
        L["DuckDB"]
        M["PySpark"]
        N["dbt"]
    end

    subgraph Analytics
        O["Silver"]
        P["Gold"]
        Q["ClickHouse"]
    end

    subgraph Orchestration
        R["Apache Airflow"]
    end

    subgraph Consumers
        S["Atlas AI"]
        T["SQL Agent Tool"]
    end

    A --> E
    B --> E
    C --> E
    E --> F
    F --> G
    G --> H
    H --> I
    E --> J
    J --> K

    I --> L
    I --> M
    L --> O
    M --> O
    O --> N
    N --> P
    P --> Q
    Q --> T
    T --> S

    R -.-> E
    R -.-> L
    R -.-> M
    R -.-> N
```

## 3. Storage Architecture

### Bronze Layer

The Bronze layer stores ingested source data in Parquet format.

Characteristics:

- Raw data preservation.
- Tenant-aware partitioning.
- Dataset-level partitioning.
- Ingestion date partitioning.
- Ingestion metadata.
- Deterministic file naming using SHA-256.

Example:

```text
bronze/
  tenant_id=tenant_001/
    dataset=orders/
      ingestion_date=2026-12-01/
        orders-<sha256>.parquet
```

### Silver Layer — Planned

Responsible for:

- Removing duplicates.
- Handling null and invalid values.
- Standardizing schemas.
- Validating foreign-key relationships.
- Handling schema evolution.
- Producing clean, query-ready datasets.

### Gold Layer — Planned

Responsible for business-level analytical models.

Expected models:

- `fct_orders`
- `fct_returns`
- `dim_customer`
- `dim_product`
- `dim_date`

Expected analytical metrics:

- Daily Revenue
- Return Rate
- Customer Lifetime Value (CLV)

## 4. Multi-Tenancy

Every dataset must preserve tenant identity.

The `tenant_id` is attached during ingestion and carried through downstream transformations.

Important rules:

1. Tenant identity must come from the trusted ingestion or authenticated application context.
2. Never trust an LLM-generated tenant identifier.
3. Every transformation must preserve tenant boundaries.
4. Warehouse queries must enforce tenant filtering.
5. Object storage paths and metadata must retain tenant identity.

## 5. Ingestion and Idempotency

The Bronze ingestion pipeline:

1. Discovers generated CSV files.
2. Calculates SHA-256 checksums.
3. Checks the PostgreSQL ingestion manifest.
4. Skips files already marked `SUCCESS`.
5. Uses DuckDB to convert CSV into Parquet.
6. Adds ingestion metadata.
7. Uploads the Parquet artifact to object storage.
8. Records the result in PostgreSQL.

The manifest enforces uniqueness on:

```sql
UNIQUE (tenant_id, dataset, checksum)
```

Current verified state:

- 15 successfully ingested files.
- 1,301 total rows.
- Repeated ingestion skips previously successful files.

## 6. Metadata Architecture

PostgreSQL currently hosts two separate databases:

- `atlas_metadata`: data platform metadata and ingestion manifest.
- `airflow`: Airflow orchestration metadata.

The ingestion manifest tracks file-level execution and storage information.

## 7. Processing Engines

| Engine | Responsibility | Current Status |
|---|---|---|
| DuckDB | Local analytical processing and Bronze conversion | Implemented |
| PySpark | Distributed data processing | Local execution tested |
| dbt | SQL modeling and testing | Planned |
| ClickHouse | Analytical warehouse | Deployed; serving integration planned |

## 8. Orchestration

Apache Airflow is deployed with `LocalExecutor` and a PostgreSQL metadata backend.

Current capabilities:

- PostgreSQL metadata backend.
- Webserver and scheduler.
- DAG discovery with zero import errors.
- `atlas_bronze_pipeline` orchestrating `generate_synthetic_data >> ingest_bronze >> verify_bronze >> verify_manifest`.
- Retry policy (`2` retries, `30s` delay), task execution timeouts, DAG run timeout, failure callback logging, and idempotent reruns.

Next milestone: Silver layer data cleaning and standardization.

## 9. Atlas AI Integration

The intended integration provides Atlas AI with access to two data paths:

### Structured Data

```text
User Question
    ↓
Atlas Agent
    ↓
SQL Tool
    ↓
Tenant-Scoped Query
    ↓
ClickHouse
    ↓
Analytical Result
```

### Unstructured Data

```text
User Question
    ↓
Atlas Agent
    ↓
Document Retrieval
    ↓
Qdrant
    ↓
Retrieved Context
```

A future unified agent workflow will combine both paths when a question requires structured analytics and document context.

## 10. Current Implementation Boundaries

Implemented and verified:

- Docker-based infrastructure.
- PostgreSQL metadata.
- S3-compatible storage.
- Synthetic multi-tenant data.
- Bronze Parquet ingestion.
- Ingestion manifest.
- Checksum-based idempotency.
- Bronze validation and PostgreSQL manifest consistency validation.
- Airflow Bronze pipeline orchestration (`atlas_bronze_pipeline`), retries, timeouts, and failure propagation.
- Local PySpark execution.

Not yet implemented end-to-end:

- Silver transformations.
- Gold dimensional models.
- dbt execution.
- ClickHouse ingestion and analytical models.
- Atlas AI warehouse integration.

This document describes the current implementation and intended target architecture. Planned components are explicitly distinguished from verified functionality.
