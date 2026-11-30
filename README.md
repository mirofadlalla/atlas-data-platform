# ADR 001: Data Platform Technology Stack

## Context

We need a data platform integrated with Atlas AI
to ingest, store, transform, and serve structured data.

## Decisions

- Python: ingestion and application logic.
- MinIO: S3-compatible object storage.
- Parquet: columnar file format.
- DuckDB: local analytical processing.
- PySpark: distributed data processing.
- dbt: SQL transformation and testing.
- ClickHouse: analytical warehouse.
- Airflow: workflow orchestration.
- Docker Compose: local infrastructure.

## Consequences

- We can run the platform locally.
- We support both local and distributed processing.
- We keep raw data separate from transformed data.
- We can integrate the warehouse with Atlas AI.# atlas-data-platform
