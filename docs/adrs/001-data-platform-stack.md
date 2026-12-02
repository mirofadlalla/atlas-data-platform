# ADR 001: Data Platform Technology Stack

- **Status:** Accepted
- **Date:** 2026-12-01

## Context

Atlas AI requires a dedicated data platform to ingest, store, transform, and serve structured and unstructured data.

The platform must support multi-tenancy, schema evolution, reliable ingestion, analytical processing, and eventual integration with Atlas AI agents.

## Decisions

| Technology | Decision | Responsibility |
|---|---|---|
| Python | Selected | Ingestion and application logic |
| S3-compatible Silo | Selected | Object storage and Data Lake |
| Parquet | Selected | Columnar storage format |
| DuckDB | Selected | Local analytical processing |
| Apache Spark / PySpark | Selected | Distributed processing |
| dbt | Selected | SQL transformations and testing |
| ClickHouse | Selected | Analytical warehouse |
| PostgreSQL | Selected | Metadata and ingestion tracking |
| Apache Airflow | Selected | Workflow orchestration |
| Docker Compose | Selected | Local infrastructure |

### Object Storage Note

The current local deployment uses `pgsty/silo`, an S3-compatible object storage implementation.

The storage interface is accessed through the S3 API using Boto3.

## Consequences

- The platform can run locally using Docker Compose.
- Raw data is stored separately from transformed datasets.
- Parquet provides an efficient columnar storage format.
- DuckDB supports lightweight local analytical processing.
- PySpark provides a path toward distributed workloads.
- PostgreSQL tracks ingestion state and metadata.
- Airflow provides workflow orchestration.
- ClickHouse provides the intended analytical serving layer.
- The architecture can integrate with Atlas AI through tenant-scoped analytical tools.

## Implementation Notes

Currently implemented:

- Docker Compose infrastructure.
- S3-compatible object storage.
- PostgreSQL metadata database.
- ClickHouse deployment.
- Airflow deployment.
- Synthetic multi-tenant data generation.
- DuckDB-based CSV-to-Parquet ingestion.
- Bronze data lake.
- Ingestion manifest and checksum-based idempotency.
- Bronze validation.
- Local PySpark execution test.

Planned:

- Silver and Gold transformations.
- dbt models and tests.
- ClickHouse analytical serving.
- End-to-end Airflow ingestion orchestration.
- Atlas AI integration.
