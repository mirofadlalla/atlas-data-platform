# Atlas Data Platform

**An end-to-end data engineering platform designed to power analytics and data-aware AI agents in Atlas AI.**

Atlas Data Platform is a multi-tenant data infrastructure for ingesting, storing, validating, transforming, and serving structured and unstructured data.

It provides the data foundation for Atlas AI, allowing its agents to answer questions using both structured analytical data and unstructured documents.

## Architecture Overview

```mermaid
flowchart TD
    A["Data Sources"] --> B["Python Ingestion"]
    B --> C["Synthetic CSV Data"]
    C --> D["DuckDB Processing"]
    D --> E["Parquet Files"]
    E --> F["S3-Compatible Object Storage"]
    B --> G["PostgreSQL Ingestion Manifest"]

    F --> H["Bronze Data Lake"]
    H --> I["Silver Transformations"]
    I --> J["Gold Data Models"]
    J --> K["ClickHouse Warehouse"]

    L["Apache Airflow"] -.-> B
    L -.-> I
    L -.-> J

    K --> M["Atlas AI SQL Tool"]
    H --> N["Future Document / Data Integration"]
    M --> O["Atlas AI Agents"]
    N --> O
```

## Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Ingestion | Python | Data ingestion and application logic |
| Object Storage | S3-compatible Silo | Data Lake storage |
| File Format | Apache Parquet | Columnar storage |
| Local Analytics | DuckDB | CSV processing and Parquet generation |
| Distributed Processing | Apache Spark / PySpark | Distributed data processing |
| Transformations | dbt | SQL transformations and testing |
| Data Warehouse | ClickHouse | Analytical queries |
| Metadata | PostgreSQL | Ingestion tracking and metadata |
| Orchestration | Apache Airflow | Workflow scheduling and execution |
| Infrastructure | Docker Compose | Local infrastructure |

## Current Implementation

### 1. Infrastructure

- Docker Compose environment.
- PostgreSQL 17.
- S3-compatible object storage using `pgsty/silo`.
- ClickHouse 25.8.
- Apache Airflow 2.10.5 with LocalExecutor.
- Persistent Docker volumes.

### 2. Synthetic Data Generation

Generated datasets for three tenants:

| Tenant | Scenario |
|---|---|
| `tenant_001` | Clean data |
| `tenant_002` | Data quality issues |
| `tenant_003` | Schema evolution |

Datasets:
- Customers
- Products
- Orders
- Order Items
- Returns

The generated dataset contains 15 CSV files and 1,301 records.

### 3. Bronze Ingestion

Implemented a Python-based ingestion pipeline that:

- Reads CSV files.
- Uses DuckDB to process and convert data into Parquet.
- Adds ingestion metadata, including `tenant_id`, `dataset`, `source_file`, and `ingested_at`.
- Uploads Parquet files to S3-compatible object storage.
- Uses SHA-256 checksums for deterministic ingestion tracking.
- Implements retry handling and per-file failure tracking.

Storage layout:

```text
bronze/
  tenant_id=tenant_001/
    dataset=customers/
      ingestion_date=YYYY-MM-DD/
        customers-<sha256>.parquet
```

### 4. Ingestion Manifest

PostgreSQL stores ingestion metadata in `ingestion_manifest`.

Tracked fields include:
- Tenant and dataset identifiers.
- Source file and checksum.
- Row count.
- S3 object key.
- Ingestion status.
- Ingestion timestamps.
- Error details.

Idempotency is enforced through a unique constraint on:

```text
(tenant_id, dataset, checksum)
```

**Verified ingestion result:**

| Metric | Result |
|---|---:|
| Parquet files | 15 |
| Total rows | 1,301 |
| Successful files | 15 |
| Failed files | 0 |

A second ingestion run correctly skips already successful files.

### 5. Apache Spark

- PySpark 4.1.0 installed.
- Java 21 configured.
- Local Spark execution successfully tested.

### 6. Airflow

- Airflow 2.10.5 infrastructure deployed with PostgreSQL metadata backend and `LocalExecutor`.
- `atlas_foundation_test` and `atlas_generate_synthetic_data` DAGs available for standalone checks.
- End-to-end Bronze orchestration DAG `atlas_bronze_pipeline` implemented and verified (`generate_synthetic_data >> ingest_bronze >> verify_bronze >> verify_manifest`), with retries (`2` retries, `30s` delay), task/DAG timeouts, failure callbacks, and idempotent reruns.

## Project Structure

```text
atlas-data-platform/
├── ingestion/
│   ├── generators/
│   ├── ingestors/
│   └── schemas/
├── lake/
├── transform/
├── warehouse/
├── orchestration/
│   ├── dags/
│   ├── logs/
│   └── plugins/
├── documents/
├── quality/
├── atlas_integration/
├── infra/
│   └── airflow/
├── scripts/
├── data/
│   ├── generated/
│   └── bronze_temp/
├── tests/
├── docs/
│   ├── architecture/
│   │   └── overview.md
│   └── adrs/
│       └── 001-data-platform-stack.md
├── docker-compose.yml
└── README.md
```

## Running Locally

### Prerequisites

- Docker and Docker Compose
- Python
- Java 21 (for local Spark execution)

### Environment Variables

Create a `.env` file containing the required credentials:

```env
POSTGRES_PASSWORD=your_password
CLICKHOUSE_PASSWORD=your_password

MINIO_ROOT_USER=your_access_key
MINIO_ROOT_PASSWORD=your_secret_key

AIRFLOW_UID=50000
AIRFLOW_ADMIN_USERNAME=admin
AIRFLOW_ADMIN_PASSWORD=your_airflow_password
AIRFLOW_ADMIN_EMAIL=admin@example.com
```

### Start Infrastructure

```bash
docker compose up -d --build
```

Check running services:

```bash
docker compose ps
```

### Generate Synthetic Data

```bash
python3 ingestion/generators/generate_data.py
```

### Initialize Metadata

```bash
set -a
source .env
set +a

python3 scripts/init_metadata.py
```

### Run Bronze Ingestion

```bash
python3 scripts/ingest_bronze.py
```

### Verify Bronze Data

```bash
python3 scripts/verify_bronze.py
```

### Verify Ingestion Manifest

```bash
python3 scripts/verify_manifest.py
```

### Run Automated Tests (inside Airflow container)

```bash
docker exec atlas-airflow-scheduler python -m unittest discover -s /opt/airflow/tests -v
```

### Access Services

| Service | URL |
|---|---|
| Airflow | http://localhost:8080 |
| S3 API | http://localhost:9000 |
| S3 Console | http://localhost:9001 |
| ClickHouse HTTP | http://localhost:8123 |
| PostgreSQL | localhost:5432 |

## Roadmap

- [x] Infrastructure foundation.
- [x] Synthetic multi-tenant data generation.
- [x] S3-compatible object storage.
- [x] CSV-to-Parquet Bronze ingestion.
- [x] Tenant isolation metadata.
- [x] Ingestion manifest.
- [x] Checksum-based idempotency.
- [x] Bronze data validation.
- [x] Initial Airflow deployment and test DAG.
- [x] Local PySpark execution test.
- [x] Airflow orchestration for Bronze ingestion.
- [ ] Silver layer data cleaning and standardization.
- [ ] PySpark transformation pipelines.
- [ ] dbt models and data quality tests.
- [ ] Gold layer dimensional models.
- [ ] ClickHouse analytical serving.
- [ ] Atlas AI SQL tool integration.
- [ ] Unified structured and unstructured retrieval.

## Design Principles

- Multi-tenancy and tenant isolation.
- Immutable raw data in Bronze.
- Idempotent ingestion.
- Schema evolution support.
- Separation of ingestion, transformation, and serving.
- Reproducible local development environment.
- Gradual adoption of distributed processing when needed.

---

**Atlas Data Platform** — Building the data foundation for Atlas AI.
