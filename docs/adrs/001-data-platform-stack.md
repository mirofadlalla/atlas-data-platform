# ADR 001: Technology Stack

## Status
Accepted

## Context

We need a data platform that can ingest,
store, transform, and serve structured data
for Atlas AI.

## Decisions

| Component | Technology | Reason |
|---|---|---|
| Ingestion | Python | Flexible data ingestion |
| Object Storage | MinIO | S3-compatible local storage |
| File Format | Parquet | Columnar analytical format |
| Local Processing | DuckDB | Lightweight SQL engine |
| Distributed Processing | PySpark | Distributed data processing |
| Transformation | dbt | SQL models and testing |
| Warehouse | ClickHouse | OLAP workloads |
| Orchestration | Airflow | Workflow scheduling |
| Infrastructure | Docker Compose | Reproducible environment |

## Consequences

- Local development without cloud costs.
- Support for batch processing.
- Separation between raw and transformed data.
- Future integration with Atlas AI.