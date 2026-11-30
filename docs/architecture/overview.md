# Atlas Data Platform Architecture

## Goal

Build a multi-tenant data platform that integrates
with Atlas AI to answer analytical questions using
structured business data.

## Architecture

1. Data Sources
   - CSV / JSON
   - REST APIs
   - PostgreSQL

2. Ingestion
   - Python-based ingestion
   - Schema validation
   - Batch metadata

3. Bronze Layer
   - MinIO Object Storage
   - Parquet files
   - Raw immutable data

4. Processing
   - DuckDB for local analytical processing
   - PySpark for distributed processing

5. Transformation
   - dbt
   - Silver: cleaned data
   - Gold: analytical models

6. Warehouse
   - ClickHouse
   - Analytical SQL queries

7. Orchestration
   - Apache Airflow

8. Atlas Integration
   - Analytics SQL Tool
   - Tenant-aware query execution

## Multi-Tenancy

Every dataset must contain tenant_id.

The tenant identity must come from the
authenticated Atlas session, never from
the LLM-generated SQL query.

Data isolation must be enforced and tested
at every relevant layer.