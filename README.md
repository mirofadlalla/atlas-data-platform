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

Implemented a Python-based ingestion pipeline (`scripts/ingest_bronze.py`) that:

- Discovers tenant directories and CSV files dynamically from `data/generated/`.
- Assigns or accepts a `run_id` (`--run-id`, `ATLAS_RUN_ID`, or `AIRFLOW_CTX_DAG_RUN_ID`) and registers execution state in `ingestion_runs`.
- Uses DuckDB to process and convert CSVs into ZSTD-compressed Parquet files.
- Enriches each row with `tenant_id`, `dataset`, `source_file`, and `ingested_at`.
- Computes both source CSV SHA-256 (`checksum`) and Parquet SHA-256 (`parquet_checksum`) plus `file_size_bytes`.
- Uploads Parquet files to S3-compatible object storage.
- Records `SUCCESS`, `FAILED`, and `SKIPPED` per-run outcomes in `ingestion_run_files` so unchanged files skipped via checksum deduplication remain linked to each run.

Storage layout:

```text
bronze/
  tenant_id=tenant_001/
    dataset=customers/
      ingestion_date=YYYY-MM-DD/
        customers-<sha256>.parquet
```

### 4. Ingestion Metadata & Schema Registry

PostgreSQL (`atlas_metadata`) stores ingestion, schema, and validation metadata across:

- `ingestion_manifest`: Content-addressed Bronze artifact registry (`UNIQUE (tenant_id, dataset, checksum)`) tracking `tenant_id`, `dataset`, `source_file`, `checksum`, `parquet_checksum`, `file_size_bytes`, `row_count`, `s3_key`, `status`, timestamps, and `error_message`.
- `ingestion_runs` & `ingestion_run_files`: Run-level execution tracking (`RUNNING`, `SUCCESS`, `PARTIAL_FAILURE`, `FAILED`) and per-run file outcomes (`SUCCESS`, `FAILED`, `SKIPPED`).
- `dataset_schemas`: Per-`(tenant_id, dataset)` schema versions and required-column contracts for metadata-driven schema evolution.
- `validation_runs` & `validation_results`: Structured Bronze validation run summaries and per-file check results (`UNIQUE (run_id, attempt_number)`).

### 5. Metadata-Driven Bronze Validation Engine

Implemented a reusable validation package under `quality/bronze/` with entrypoint `validate_ingestion(run_id)`:

- **Dynamic discovery**: Scopes paginated S3 listing (`list_objects_v2`) to partition prefixes touched by the run and reconciles expected manifest entries against actual S3 objects (missing, unexpected, and duplicate registrations).
- **File & row integrity**: Verifies S3 object size, optional Parquet SHA-256 checksum, DuckDB Parquet readability, single-pass row counts against `ingestion_manifest.row_count`, and empty-dataset rules.
- **Tenant & dataset isolation**: Validates partition paths and row-level `tenant_id` / `dataset` values against trusted PostgreSQL manifest metadata.
- **Schema evolution**: Compares actual DuckDB schemas against `dataset_schemas` per `(tenant_id, dataset)`, allowing additive evolution while rejecting removed required columns or incompatible type changes.
- **Bounded parallelism & cleanup**: Downloads each object once to a collision-safe temp directory using `ThreadPoolExecutor` and deletes temp files immediately after inspection.

### 6. Silver Data Layer (PySpark)

Implemented the metadata-driven Silver transformation and quarantine layer under `transform/silver/` (`scripts/run_silver.py`):

- **Bronze Gate Prerequisite**: Verifies `validation_runs.status == 'PASSED'` for the target `ingestion_run_id` before processing.
- **Physical vs. Canonical Schema**: Inspects physical Bronze Spark schemas, reconciles against `dataset_schemas` (`SilverSchemaRegistry` with Spark/DuckDB type normalization), casts to canonical Silver types (`DECIMAL(18,2)`, `DATE`, `BIGINT`, `STRING`), fills allowed missing optional columns with `NULL`, rejects missing required columns or incompatible type changes, and preserves additive/unknown columns (such as `tenant_003` `orders` columns `currency`, `sales_channel`, `source_updated_at`).
- **Dataset Transformations**: PySpark DataFrame pipelines for `customers`, `products`, `orders`, `order_items`, and `returns` (plus generic pass-through for new datasets) enforcing whitespace trimming, blank-to-`NULL` normalization, numeric/email/status validation, intra-tenant FK checks, and deterministic deduplication.
- **Quarantine & Row Accounting**: Invalid rows are isolated to `quarantine/` with `tenant_id`, `dataset`, `source_s3_key`, `ingestion_run_id`, `rejection_reason`, `validation_rule_id`, `processing_timestamp`, and `transformation_version`, preserving `input_rows = accepted_rows + rejected_rows` and `cleaned_rows = accepted_rows - deduplicated_rows`.
- **Safe Publishing & Idempotency**: Tracks runs and outputs in `silver_processing_runs` and `silver_dataset_outputs`, stages and verifies Parquet outputs before publishing to S3 with `_manifest.json`, and skips unchanged `(input_checksums, schema_version, transformation_version)` inputs unless `--force` is specified.
- **Runtime S3 Mode**: Uses `S3Storage` staging by default (`ATLAS_SPARK_S3_MODE=staged`) because PySpark 4.1.0 does not bundle `hadoop-aws` JARs, with optional `s3a` mode when Hadoop AWS JARs are configured.

Silver storage layout:

```text
silver/
  tenant_id=tenant_001/
    dataset=orders/
      part-<token>-00000.parquet
      _manifest.json

quarantine/
  tenant_id=tenant_002/
    dataset=order_items/
      part-<token>-00000.parquet
      _manifest.json
```

### 7. Apache Spark

- PySpark 4.1.0 installed with Java 21 on host; `infra/airflow/Dockerfile` updated with `openjdk-17-jre-headless` and `pyspark==4.1.0` for container execution.
- Local Spark execution configured with loopback driver settings (`SPARK_LOCAL_IP=127.0.0.1`).

### 8. Airflow

- Airflow 2.10.5 infrastructure deployed with PostgreSQL metadata backend and `LocalExecutor`.
- `atlas_foundation_test` and `atlas_generate_synthetic_data` DAGs available for standalone checks.
- End-to-end orchestration DAG `atlas_bronze_pipeline` runs:
  `generate_data >> ingest_bronze >> bronze_validation >> persist_validation_report >> silver_gate >> silver_transform >> silver_validation`
  propagating `{{ run_id }}`, persisting Bronze validation reports idempotently, blocking Silver via fail-closed `silver_gate`, executing Silver transformations, and verifying Silver/Quarantine outputs.

## Project Structure

```text
atlas-data-platform/
├── ingestion/
│   ├── generators/
│   ├── ingestors/
│   └── schemas/
├── lake/
├── transform/
│   └── silver/
│       ├── config.py
│       ├── pipeline.py
│       ├── quality.py
│       ├── reader.py
│       ├── schema_registry.py
│       ├── schema_resolver.py
│       ├── writer.py
│       └── transformations/
│           ├── customers.py
│           ├── order_items.py
│           ├── orders.py
│           ├── products.py
│           └── returns.py
├── warehouse/
├── orchestration/
│   ├── dags/
│   ├── logs/
│   └── plugins/
├── documents/
├── quality/
│   └── bronze/
│       ├── config.py
│       ├── manifest_repository.py
│       ├── parquet_validator.py
│       ├── s3_storage.py
│       ├── schema_validator.py
│       ├── tenant_validator.py
│       ├── validation_engine.py
│       └── validation_report.py
├── atlas_integration/
├── infra/
│   └── airflow/
├── scripts/
├── data/
│   ├── generated/
│   └── bronze_temp/
├── tests/
│   ├── fakes.py
│   ├── silver_fakes.py
│   ├── test_airflow_dag.py
│   ├── test_bronze_integrity_and_discovery.py
│   ├── test_bronze_tenant_and_schema.py
│   ├── test_ingestion_and_live_integration.py
│   ├── test_silver_customers.py
│   ├── test_silver_idempotency.py
│   ├── test_silver_order_items.py
│   ├── test_silver_orders.py
│   ├── test_silver_pipeline.py
│   ├── test_silver_products.py
│   ├── test_silver_returns.py
│   ├── test_silver_schema_evolution.py
│   └── test_silver_tenant_isolation.py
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
# Optional explicit run ID:
python3 scripts/ingest_bronze.py --run-id my_run_001
```

### Verify Bronze Data

```bash
# Validates the latest run (or pass --run-id) and optionally persists the report
python3 scripts/verify_bronze.py --persist
```

### Verify Ingestion Manifest

```bash
python3 scripts/verify_manifest.py
```

### Run Silver Transformations & Validation

```bash
SPARK_LOCAL_IP=127.0.0.1 python3 scripts/run_silver.py --mode all
```

### Run Automated Tests

Inside the Airflow container (after rebuilding with `docker compose up -d --build`):

```bash
docker exec atlas-airflow-scheduler python -m unittest discover -s /opt/airflow/tests -v
```

From the host (offline unit & synthetic PySpark tests; set `POSTGRES_PASSWORD`/`MINIO_ROOT_USER`/`S3_ENDPOINT_URL=http://localhost:9000` to include live DB/S3 tests):

```bash
SPARK_LOCAL_IP=127.0.0.1 python3 -m unittest discover -s tests -v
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
- [x] Metadata-driven Bronze validation engine (`quality/bronze/`).
- [x] Initial Airflow deployment and test DAG.
- [x] Local PySpark execution test.
- [x] Airflow orchestration for Bronze ingestion.
- [x] Airflow DAG integration for run-scoped validation persistence & fail-closed Silver gate.
- [x] Modular synthetic test suite covering multi-tenant, multi-file, schema evolution, and failure scenarios.
- [x] Silver layer data cleaning, standardization, quarantine, and PySpark transformation pipelines (`transform/silver/`).
- [ ] Live container rebuild & end-to-end Airflow verification for Silver tasks.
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
