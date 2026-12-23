# Atlas Data Platform

**A multi-tenant data platform that turns whatever a tenant uploads into trustworthy, queryable data for Atlas AI agents.**

Tenants send real files (CSV, Excel, JSON, Parquet) through an **authenticated upload API** that hands out presigned S3 URLs (or, for operators, a landing folder). The platform verifies and stores them faithfully, **profiles every column, infers what each column means and how tables join, writes a versioned contract** for each dataset, cleans the data through a generic rule engine, serves it from ClickHouse, and publishes a **semantic catalog and guarded SQL tools** so an agent can answer questions without ever touching another tenant's data or any PII column.

Nothing about a tenant's schema is hardcoded. A *domain pack* (data, not code) is an optional, opt-in set of extra rules; the only one in the repo is an e-commerce demo under `examples/ecommerce/`.

## Architecture Overview

```mermaid
flowchart TD
    U["Upload API (FastAPI)<br/>JWT gives the tenant, presigned POST"] -->|"direct upload"| X["Object storage<br/>verified artifact, content-addressed"]
    X --> Y["stage_uploads (Airflow)"]
    Y --> A
    P["Files placed by an operator"] --> A["Landing zone<br/>CSV / TSV / Excel / JSON / Parquet"]
    A --> B["File gate<br/>type, size, zip-bomb, limits"]
    B -->|refused| R["rejected/ + reason"]
    B --> C["Bronze: raw-faithful Parquet<br/>(text stays text, names cleaned)"]
    C --> ID["Identity: artifact + snapshot<br/>(tenant, dataset, content checksum)"]
    C --> D["Column profiler<br/>types, nulls, ranges, patterns<br/>raw values default-deny"]
    D --> E["Classifier<br/>roles, keys, joins, fact/dimension"]
    E --> F["Contract builder + approval policy<br/>versioned, reviewable"]
    F -->|approved contract| G["Silver engine (PySpark)<br/>contract rules + optional domain pack"]
    C --> G
    G --> H["Silver + Quarantine (S3)"]
    H --> I["ClickHouse loader<br/>DB per tenant, atomic swap"]
    I --> J["Generic Gold<br/>daily rollups, join views"]
    I --> K["Semantic catalog (per tenant)"]
    K --> L["Agent tools<br/>catalog slice, guarded SQL, sample values"]
    J --> L
    L --> M["Atlas AI agent"]

    N["PostgreSQL metadata (Alembic migrations)<br/>identity, manifest, profiles, contracts, catalogs, audit"] -.-> U
    N -.-> C
    N -.-> F
    N -.-> K
    O["Apache Airflow"] -.-> Y
    O -.-> C
    O -.-> G
    O -.-> I
```

## Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Upload API | FastAPI, PyJWT, boto3 | Authenticated presigned uploads, server-side verification |
| Landing & Bronze | Python, DuckDB, openpyxl | File gate, format sniffing, raw-faithful Parquet conversion |
| Object storage | S3-compatible (`pgsty/silo`) | Uploaded artifacts, Bronze, Silver and quarantine data lake |
| File format | Apache Parquet (ZSTD) | Columnar storage |
| Profiling / classification | Python + DuckDB | Column statistics, roles, keys, relationships |
| Contracts | Python, PostgreSQL (`JSONB`) | Versioned per-dataset contracts and approval policy |
| Silver | PySpark 4.1 + declarative rule engine (`pyyaml`) | Typing, validation, quarantine, deduplication |
| Serving | ClickHouse 25.8 (`clickhouse-connect`) | Per-tenant analytical database |
| SQL safety | `sqlglot` | Static validation of agent SQL |
| Metadata | PostgreSQL 17 | Identity, manifest, profiles, contracts, catalogs, audit |
| Schema migrations | Alembic (SQLAlchemy) | Versioned metadata schema |
| Orchestration | Apache Airflow 2.10 | End-to-end pipeline |
| Infrastructure | Docker Compose | Local environment |

## How a tenant dataset flows

1. **Upload or land.** A file arrives through the upload API (the caller is authenticated, the tenant comes from the token, the file goes straight to S3 and is verified when the caller says it is done; `stage_uploads` then copies it into the landing zone), or an operator places it under `<landing>/tenant_id=<id>/`. The gate refuses unsupported, empty, oversized, corrupt or zip-bomb files and says why.
2. **Bronze.** The file is converted to Parquet **without reinterpreting values**: text formats keep every column as text (leading zeros survive, bad cells survive), Parquet keeps native types. Column names become snake_case; the original names and the sniffed encoding/delimiter are kept in the file metadata. The upload is recorded as an immutable **artifact** and each run seals a **snapshot** per dataset.
3. **Profile.** Every column gets null rate, distinct count, ranges, patterns (email, phone, national id, IBAN, IP, URL, UUID, currency, country) and an **inferred type** decided from the values (day-first vs month-first dates resolved from the data, leading-zero IDs kept as text). Raw values are only kept for columns that are provably categorical and safe.
4. **Classify.** Each column gets a **role** (identifier, amount, quantity, category, status, event date, email, ...) with confidence and the evidence behind it; primary keys and **join relationships are measured on the real data** (value containment), and each table is labelled fact or dimension.
5. **Contract.** The result becomes a versioned contract per dataset: column types, roles, PII class, keys, deduplication ordering and generated quality rules. Low-risk changes are auto-approved; anything that could change meaning is held for a person.
6. **Silver.** The generic engine compiles the approved contract (and an opted-in domain pack, if any) into PySpark rules; invalid rows go to quarantine with the rule that rejected them. A dataset with no approved contract and no pack is not processed.
7. **Serve.** Silver is loaded into the tenant's ClickHouse database, daily rollups and join views are generated, and the tenant's read-only agent user is granted exactly what it may read.
8. **Ask.** The agent gets a catalog slice for its question, writes SQL, and the platform validates and runs it as the tenant's own user.

## Tenancy and security at a glance

| Concern | Control | Where |
|---|---|---|
| Who is the tenant of an upload? | The UUID in a verified JWT claim (signature, expiry, issuer, audience, scope). Nothing in the URL or body can name another tenant. | Upload API |
| What may be uploaded? | Type, size, name and optional sha256 checked up front; S3 holds the upload to the exact key, content type and size; the API re-verifies the bytes and freezes them under a content-addressed key. | Upload API |
| Cross-tenant links in metadata | Every link between a dataset, artifact and snapshot carries `tenant_uuid` and `logical_dataset_id` in a composite foreign key; an artifact's content and every snapshot are immutable (triggers). | PostgreSQL |
| Cross-tenant data in the lake | Tenant and dataset isolation checked at path and row level by Bronze validation. | `quality/bronze/` |
| Cross-tenant reads in serving | One ClickHouse database and one read-only, resource-limited user per tenant; the names are collision-free. The database, not only the validator, denies other tenants' data. | `serving/` |
| PII | Contract PII classes; the agent user is granted only non-PII columns; the SQL guard is a second layer. | `serving/`, contracts |
| Sensitive values in metadata | Profiles keep raw values only for provably categorical, non-personal columns; everything else is statistics only. | `ingestion/profiling/privacy.py` |
| Hardcoded behaviour by name | None: a dataset called `orders` has no built-in meaning; packs are opt-in and fail loudly if misconfigured. | Silver |

These are layers, not guarantees: PII detection is heuristic, and the ClickHouse grants have not yet been verified on a real server (see *Status*).

## Current Implementation

### 1. Infrastructure

- Docker Compose environment: PostgreSQL 17, S3-compatible storage (`pgsty/silo`), ClickHouse 25.8, Airflow 2.10.5 (LocalExecutor), the upload API (`atlas-api`), persistent volumes.
- The Airflow image installs PySpark 4.1, `openpyxl`, `pyyaml`, `pyarrow`, `sqlglot` and `clickhouse-connect`. It already ships SQLAlchemy 1.4, Alembic and psycopg2 (Airflow's own database connection is `postgresql+psycopg2://`), which the migrations are written to run on; do not install SQLAlchemy into it.
- The upload API has its own small image (`infra/api/Dockerfile`: no Spark, DuckDB or pandas).

### 2. Demo Data (optional, `examples/ecommerce/`)

A deterministic generator for three synthetic tenants, used by the demo and as a test fixture. **Nothing in production code imports it** (`tests/test_production_isolation.py` enforces that), and it never writes into the platform's landing zone by default.

| Tenant | Scenario |
|---|---|
| `tenant_001` | Clean data |
| `tenant_002` | Data quality issues |
| `tenant_003` | Schema evolution |

Datasets: customers, products, orders, order items, returns (15 CSV files, 1,301 records). `examples/ecommerce/README.md` explains how to run the demo, including the opt-in e-commerce domain pack.

### 3. Upload API (presigned uploads, `api/`, `scripts/upload_sessions.py`)

Files reach the platform through an authenticated API instead of someone dropping them in a folder. The API never receives the file: it hands out a presigned URL and S3 receives the bytes directly.

```
caller ── POST /v1/datasets/orders/uploads ─────────▶ API   checks the token, dataset name, type, size;
        ◀─ { url, fields }  (presigned POST) ───────        creates a session
caller ── multipart POST of the file ───────────────▶ S3    S3 itself enforces key, content type, exact size
caller ── POST /v1/uploads/{id}/complete ───────────▶ API   reads the object back, verifies, registers the artifact
Airflow: stage_uploads ─▶ ingest_bronze ─▶ ...              the existing pipeline, unchanged
```

**Identity comes from the token, not the request.** The tenant is the UUID in a verified JWT claim (`tenant_id` by default; signature, expiry, issuer and audience checked; the `atlas:upload` scope required). Nothing in the URL or body can name another tenant, and another tenant's upload id answers `404`. Tenants are created by an operator (`python scripts/create_tenant.py acme --name "Acme"` prints the UUID to put in the token; `--status suspended` locks one out). The caller names the **logical dataset** (`/v1/datasets/orders/...`); the file name is only a label.

**What is checked, and where**

| When | Check |
|---|---|
| Request | token; dataset name (`[A-Za-z0-9_-]`, 1-63); extension is a supported type (archives refused); size within `ATLAS_MAX_FILE_MB`; optional `sha256`; tenant active; at most `ATLAS_MAX_PENDING_UPLOADS` pending |
| Upload (by S3, from the signed policy) | exact key, exact `Content-Type`, `content-length-range` = the declared size, expiry (`ATLAS_UPLOAD_URL_TTL_SECONDS`, default 15 min) |
| Complete | size again; first bytes against the extension (an `.xlsx` must be a zip, a `.csv` must not be); sha256 streamed and compared with the declared one; session still within its window |
| Then | the object is copied to `artifacts/<tenant>/<sha256>` only if it is still the version that was verified (ETag), and the temporary key is deleted, so a caller who still holds the presigned form cannot swap the content afterwards |
| Ingest | the existing `gate_check` (zip bombs, encodings, ...) |

Re-uploading identical content to the same dataset is not an error: it returns the existing artifact with `"duplicate": true`. A rejected upload is final and its object is deleted.

**Using it** (`scripts/upload_file.py` is a reference client; any HTTP client works with the returned `url` and `fields`, sending the file last):

```bash
python scripts/create_tenant.py acme --name "Acme"            # prints the tenant UUID
ATLAS_TOKEN=<jwt with tenant_id=<uuid>, scope "atlas:upload"> \
  python scripts/upload_file.py --api http://localhost:8000 --dataset orders orders.csv
```

**Configuration** (the service refuses to start without a complete auth configuration):

| Variable | Meaning |
|---|---|
| `ATLAS_JWT_ISSUER`, `ATLAS_JWT_AUDIENCE` | required |
| `ATLAS_JWT_JWKS_URL` **or** `ATLAS_JWT_PUBLIC_KEY` **or** `ATLAS_JWT_SECRET` | exactly one. Algorithms default to `RS256` (`HS256` with a secret of 32+ bytes, for development). They are fixed here, never read from the token, and symmetric/asymmetric algorithms cannot be mixed with the wrong key type |
| `ATLAS_JWT_TENANT_CLAIM`, `ATLAS_JWT_UPLOAD_SCOPE` | `tenant_id`, `atlas:upload` |
| `ATLAS_UPLOAD_BUCKET` | `atlas-uploads` |
| `S3_ENDPOINT_URL` / `ATLAS_S3_PUBLIC_ENDPOINT_URL` | internal address for reading objects / the address **callers** reach S3 at. A presigned URL is only valid for the host it was signed for, so the public one must be set whenever S3 is not directly reachable by that name |
| `ATLAS_UPLOAD_S3_ACCESS_KEY`, `ATLAS_UPLOAD_S3_SECRET_KEY` | credentials of a service account limited to the upload bucket. The MinIO root user is only a development fallback |
| `ATLAS_MAX_FILE_MB`, `ATLAS_UPLOAD_URL_TTL_SECONDS`, `ATLAS_MAX_PENDING_UPLOADS` | `1024`, `900`, `50` |
| `ATLAS_API_CORS_ORIGINS` | comma-separated origins, for browser clients |
| `ATLAS_ENSURE_UPLOAD_BUCKET` | `1` creates the bucket at startup (development only) |

Run it with `docker compose up atlas-api` or `uvicorn --factory api.app:create_app`; `GET /healthz` and `/readyz` need no token.

**Before production**

- Create a least-privilege S3 account for the API and Airflow: `s3:GetObject`, `PutObject`, `DeleteObject`, `ListBucket` on the upload bucket only. A presigned URL carries only the signing account's rights for that one key, but the account should still be narrow.
- Configure **CORS on the bucket** if browsers upload directly (allow `POST` from your origins), and a **lifecycle rule** expiring `uploads/` after a day or two as a backstop for abandoned objects (`stage_uploads` also cleans expired sessions). Neither is set by this repository.
- Put the API behind TLS, and keep the S3 public endpoint on HTTPS: the presigned form is a bearer credential for its key.

**Known limits.** Verification runs inside the `complete` request, so a very large file means a long request (a background verifier fed by S3 events would remove that). There is no per-tenant storage quota or request rate limit beyond the pending-upload cap. The newest completed upload of a dataset replaces the previous one at staging (an older completed one becomes `superseded`), and a dataset should keep one file format. Silver and serving read by snapshot (see *Identity*), but only the latest published Silver version exists.

### 4. Landing Zone & Bronze Ingestion (`scripts/ingest_bronze.py`, `ingestion/ingestors/landing.py`)

- Discovers `<landing>/tenant_id=<id>/<file>` (plain `<id>/` folders also work). Dataset name is the cleaned file name; a workbook with several non-empty sheets becomes one dataset per sheet (`<file>__<sheet>`).
- **File gate** before any read: type, size (`ATLAS_MAX_FILE_MB`), emptiness, archive and zip-bomb limits, column and row limits (`ATLAS_MAX_COLUMNS`, `ATLAS_MAX_ROWS`). A refused file is recorded `FAILED` with `REJECTED: <reason>` and moved to `<landing>/rejected/<tenant>/` with a `.reason.json`.
- **Sniffing**: encoding (BOM, UTF-8, Windows-1256 Arabic, Windows-1252), delimiter (`, ; tab |`), quoting.
- **Raw-faithful conversion**: CSV/TSV/Excel/JSON land with every column as text; Parquet keeps native types. A ragged CSV is rejected, never silently reshaped.
- **Column names** cleaned to snake_case (Unicode letters, e.g. Arabic headers, are kept). A source column named like a lineage column (`tenant_id`, `dataset`, `source_file`, `ingested_at`) becomes `source_<name>` so it can never override the platform's tenant column.
- Adds `tenant_id`, `dataset`, `source_file`, `ingested_at`; computes source and Parquet SHA-256 checksums; uploads to object storage; records outcomes per run (`SUCCESS`, `FAILED`, `SKIPPED` via checksum idempotency).
- Profiling runs right after a file lands (best effort; `ATLAS_PROFILE=0` disables it).
- Registers every file as an immutable **upload artifact** (identity: tenant + dataset + content checksum; see *Identity*), before anything else, rejected files included, and seals one **snapshot** per dataset at the end of the run.
- An empty landing zone, or one holding only unsupported files, fails the run (`FAILED` with a clear message); it never flows through as an empty "success".
- Files arrive here either from the upload API (`stage_uploads` copies each dataset's newest completed upload to `<landing>/tenant_id=<id>/<dataset><ext>`) or placed by an operator. Ingestion cannot tell the difference.

```text
bronze/
  tenant_id=tenant_001/
    dataset=customers/
      ingestion_date=YYYY-MM-DD/
        customers-<sha256>.parquet
```

### 5. Identity: tenant, dataset, artifact, snapshot (`scripts/identity_repository.py`)

A file name is not an identity. Migration `0002` and `scripts/identity_repository.py` separate five things:

| Concept | Identity | Notes |
|---|---|---|
| **tenant** | UUID (`tenants.id`) | `external_id` is the name used so far (the landing folder); an auth layer should map its claims to the UUID. Names that differ only by case or punctuation are different tenants. |
| **logical dataset** | tenant + name | What the tenant calls it (`orders`). |
| **upload artifact** | tenant + dataset + **content checksum** | One uploaded file. `display_filename` is only a label: the same content under another name is the same artifact. Content columns are immutable (trigger). |
| **dataset snapshot** | dataset + fingerprint of its artifacts' checksums | Immutable set of artifacts; re-ingesting identical content returns the same snapshot. `snapshot_artifacts` lists the members. |
| **manifest row** | tenant + dataset + checksum (unchanged) | New nullable `artifact_id` links it to its artifact. |

Every link carries `tenant_uuid` and `logical_dataset_id` in a composite foreign key, so an artifact of one tenant or dataset cannot be placed in another's snapshot even by a buggy writer. `ingest_bronze` registers each file as an artifact before anything else (rejected files included) and seals one snapshot per dataset at the end of the run. A new file for a dataset replaces the previous one, as Bronze and Silver already treat it, so a snapshot holds the artifacts of one run, not the dataset's history. Databases that predate `0002` are backfilled from `ingestion_manifest` by the migration.

**A dataset is *at* a snapshot.** `logical_datasets.current_snapshot_id` (a composite foreign key, so it can only point at a snapshot of that tenant and dataset) is moved by ingestion to the snapshot a run sealed or re-confirmed. Going back to earlier content (A, then B, then A again) returns the original snapshot A and moves the pointer back to it: no history is rewritten and no duplicate is created. A run in which a dataset's new file was refused leaves it where it was.

**Every reader starts from that pointer**, through `scripts/snapshot_reader.py`: classification and contract building (`classify_bronze`, `resolve_contracts`) read the Bronze file and profile of the current snapshot, the catalog (`build_catalog`) describes it, and serving (`load_clickhouse`) loads its data. A test fails if any other code goes back to choosing "the latest file, profile or output by time".

Silver and serving carry the snapshot too: `silver_dataset_outputs.snapshot_id` records what a Silver output was built from and `serving_loads.snapshot_id` what ClickHouse holds. Silver publishes **one version per dataset in place**, so only its latest output still exists on S3. The loader therefore serves that output and marks it **`STALE`** (in the load report, and in the log line) when it was not built from the dataset's current snapshot, for instance while Silver is waiting for a contract to be approved; it never presents older data as current. The catalog's fingerprint includes the served snapshot, so a new data snapshot is a new catalog version (row counts and freshness no longer stay as they were until a contract changed). `evaluate_serving` refuses to compare ClickHouse with Silver files that are not the data ClickHouse holds.

Not yet done: the dataset name of a file placed in the landing folder is still derived from the file name the dataset name is still derived from the file name (through the upload API the caller names the logical dataset); the text `tenant_id` columns of the older tables are not yet UUIDs; and only the latest Silver output is kept, so going back to earlier content rebuilds it rather than reading an older version (that arrives with a table format that keeps versions).

### 6. Metadata (PostgreSQL `atlas_metadata`)

| Table | Purpose |
|---|---|
| `tenants`, `logical_datasets` | Tenant UUIDs (with `external_id` and `status`) and the datasets a tenant names |
| `upload_artifacts`, `dataset_snapshots`, `snapshot_artifacts` | Immutable uploaded files and the sets of them that ingestion sealed (see *Identity*); `logical_datasets.current_snapshot_id` is where each dataset is now |
| `upload_sessions` | One row per presigned upload: what was declared, where it was put, how it ended |
| `ingestion_manifest`, `ingestion_runs`, `ingestion_run_files` | Content-addressed Bronze registry and per-run outcomes (the manifest links to its artifact) |
| `dataset_schemas` | Per-dataset schema versions used by Bronze validation and Silver |
| `validation_runs`, `validation_results` | Bronze validation reports |
| `silver_processing_runs`, `silver_dataset_outputs` | Silver run tracking and idempotency |
| `dataset_profiles` | Latest column profile per landed file (`JSONB`) |
| `schema_inference_runs` | Versioned tenant inference: roles, keys, relationships |
| `dataset_contracts` | Versioned contracts; a database rule allows only one `approved` version per dataset |
| `serving_loads` | What was last loaded to ClickHouse (skip-if-unchanged) |
| `tenant_catalogs` | Versioned semantic catalogs |
| `agent_query_audit` | Every agent tool call, per tenant |

#### Migrations

The Postgres metadata schema is defined by Alembic migrations in `migrations/versions/`, not by SQL embedded in a script. `ensure_manifest_table()` (called by every pipeline step) runs `upgrade head`, so a normal run keeps the schema current; to run it by hand use `python scripts/migrate_metadata.py` (`--current` shows the revision).

- `0001` is the baseline: the previous `init_metadata.py` DDL, unchanged and `IF NOT EXISTS`, so it works on a new database **and** on one created before Alembic, with no `stamp` step. It cannot be downgraded.
- `0002` is the identity model (below); `0003` adds `upload_sessions` and `tenants.status` (upload API); `0004` adds the current-snapshot pointer and records the snapshot on Silver outputs and serving loads (existing databases are backfilled so each dataset's latest successful file is its current snapshot, exactly what readers used to pick). Unlike the baseline they can be downgraded, which restores the previous schema exactly.
- Concurrent runs are serialised with a Postgres advisory lock.
- To add a migration: `alembic revision -m "what changes"` (uses `alembic.ini`), write `upgrade()`/`downgrade()` with `op.*`, and keep a single head (a test fails on branches).
- `migrations/env.py` picks the driver from the SQLAlchemy version: psycopg 3 with SQLAlchemy 2.x, psycopg2 with 1.4 (what the Airflow image pins). Do not install SQLAlchemy into the Airflow image.

### 7. Bronze Validation (`quality/bronze/`)

Entrypoint `validate_ingestion(run_id)`: reconciles manifest against S3 (missing, unexpected, duplicate objects), verifies object size / checksum / readability / row counts, checks tenant and dataset isolation at path and row level, and compares schemas against `dataset_schemas` (additive evolution allowed; removed required columns or incompatible type changes rejected). Downloads are bounded-parallel with immediate cleanup.

### 8. Column Profiling (`ingestion/profiling/profiler.py`)

Produces, for every non-lineage column: null rate (blank counts as null), distinct count (exact, approximate on very large files), length range, numeric stats and percentiles, date ranges, pattern shares, top values for low-cardinality columns, and flags (`constant`, `mostly_null`, `leading_zeros`, `pii_hint`, `possible_boolean`, `ambiguous_date`, `comma_decimal`, `unique_key_candidate`).

**Type inference** picks the narrowest type that parses at least 99% of non-null values, so a few bad cells do not change a column's type. The profile also carries the source column mapping and dialect read back from the Parquet metadata.

**Raw values are default-deny** (`ingestion/profiling/privacy.py`). A profile is stored in Postgres and feeds contracts and the catalog, so it is not allowed to become a second copy of tenant data. There are no `samples` at all. `top_values` are kept only for a column that is categorical (low-cardinality text, or a small integer code/flag), has no personal/contact name hint (token-based, English and Arabic: `first_name`, `email`, `national_id`, `الاسم`, ...), and whose values are single short words matching no detector (email, phone, Egyptian national id, card number via Luhn, IBAN, IP, URL, long digit runs). Every other column keeps statistics only and records why in `values_withheld`. PII-flagged columns and long all-digit identifiers also get no min/max/percentiles. Trade-off: multi-word categories (`United States`, `in progress`) are withheld too, so they get no learned value-set rule. These are heuristics, not a guarantee; a first contract is still reviewed by a person. Profiles stored before this policy are cleaned with `python scripts/scrub_profiles.py [--dry-run] [--report-contracts]`.

### 9. Classification & Relationships (`ingestion/classification/classifier.py`, `scripts/classify_bronze.py`)

- **Roles** per column with confidence, evidence strings and a close alternative when one exists; weak calls are marked `needs_review` and appear in a review queue.
- **Primary keys**: a single unique column (preferring one whose name matches the table), else a unique combination of up to three columns.
- **Relationships** are reported only when value containment is measured on the real data (default threshold 90%); whole-number IDs additionally need a name match because small integer IDs overlap by accident. Each carries containment, orphan count, cardinality and confidence; the best parent per child column is kept.
- **Table kind**: fact, dimension or unknown, from foreign keys, measures and dates.
- Results are stored as a new `schema_inference_runs` version per tenant.

### 10. Contracts & Approval Policy (`ingestion/contracts/`, `scripts/resolve_contracts.py`)

A contract is one JSON document per `(tenant, dataset)`: columns (source name, clean name, target type, role, nullability, PII class, description, confidence, evidence), primary key, deduplication ordering column, relationships, generated quality rules and load mode.

**Generated rules**: required key, `CAST_FAILED:<col>` for typed columns, deduplication on the key (hard / always on); foreign keys, measure ranges, category value sets and date plausibility (soft, **observe** mode). Learned rules start in `observe` and need an approval to be enforced.

**Who approves what**

| Change | Handling |
|---|---|
| First contract for a dataset | Proposed for one human review |
| New column; optional column disappears; integer to decimal; relationship added/removed | Auto-approved |
| Key or required column disappears; incompatible type change; key change; role change on a key or measure; a rule promoted to enforce | Held for approval |

Before diffing, the new contract is stabilised against the approved one (an approved type that still covers the data is kept; an approved role is replaced only by a confident one; vanished optional columns are carried forward as absent) so profiling noise does not create false changes.

```bash
python3 scripts/resolve_contracts.py --tenant tenant_001                       # build / refresh
python3 scripts/resolve_contracts.py --tenant tenant_001 --review              # review sheet
python3 scripts/resolve_contracts.py --tenant tenant_001 --approve orders --by omar
python3 scripts/resolve_contracts.py --tenant tenant_001 --overrides edits.json --by omar
python3 scripts/resolve_contracts.py --tenant tenant_001 --promote orders:RANGE:total_amount --by omar
python3 scripts/resolve_contracts.py --tenant tenant_001 --approve-all --by omar   # synthetic/demo tenants only
```

### 11. Silver Data Layer (PySpark, `transform/silver/`)

- **Bronze gate**: processes only runs whose Bronze validation `PASSED`.
- **Physical vs canonical schema**: reconciles Bronze schemas against `dataset_schemas`. There is no built-in schema table: a typed schema is imposed only by an opted-in domain pack (`columns:` in the pack YAML: text Bronze is cast to the declared types, optional missing columns become `NULL`, required-column loss and incompatible changes are rejected). Everything else passes through unchanged and is typed by its approved contract with safe casts. Additive columns are always preserved.
- **Generic engine** (`transform/silver/engine/`): declarative rule specs are compiled into the shared quality / quarantine / deduplication code. Rule types: `required`, `min_value`, `value_range`, `allowed_values`, `pattern`, `foreign_key`, `cast_failed`, `date_plausible`.
- **Domain pack** (opt-in; the e-commerce demo is `examples/ecommerce/packs/ecommerce.yaml`, enabled with `ATLAS_DOMAIN_PACK`): the five original transformations expressed as data, with the same rule IDs, reasons and thresholds. A regression test requires identical accepted / rejected / deduplicated counts against the legacy code on all three synthetic tenants.
- **Contract-driven datasets**: with `ATLAS_USE_CONTRACTS=1`, an approved contract adds `try_cast` typing (a bad value never crashes the run; it is quarantined as `CAST_FAILED:<col>`) and observe-mode rules, and defines everything for datasets that have no pack. Where a pack also covers the dataset, the pack wins on what it states. The contract hash is part of the transformation version, so a new contract re-runs the dataset.
- **Observe-mode rules** are counted (`soft_rule_counts`) but never reject rows.
- **Ordering and blast radius**: datasets run parents-first from the foreign-key graph; when a dataset fails only its children are held.
- **Quarantine & accounting**: invalid rows go to `quarantine/` with `rejection_reason` and `validation_rule_id`; `input_rows = accepted_rows + rejected_rows` and `cleaned_rows = accepted_rows - deduplicated_rows`.
- **Safe publishing**: staged and verified Parquet with `_manifest.json`; unchanged `(input checksums, schema version, transformation version)` is skipped unless `--force`.
- **No pack by default.** A dataset's name carries no built-in behaviour: a dataset called `orders` is processed from its approved contract (or generic standardization if it has none), exactly like any other. Set `ATLAS_DOMAIN_PACK` to a pack name (looked up in `transform/silver/packs/`) or a YAML path to add that pack's rules; an unreadable value fails the run instead of silently falling back.
- **Contract mode skips what nothing defines.** With `ATLAS_USE_CONTRACTS=1` (the Airflow DAG), a dataset that has neither an approved contract nor a pack is not processed: it is reported as `SKIPPED_NO_CONTRACT` in the run report (not written as a Silver output row) and waits for its contract to be approved. If nothing at all could be processed the run fails instead of finishing empty.
- `ATLAS_SILVER_ENGINE=legacy` restores the original hand-written, name-keyed transformations (kept only for regression comparison).

```text
silver/tenant_id=tenant_001/dataset=orders/part-<token>-00000.parquet, _manifest.json
quarantine/tenant_id=tenant_002/dataset=order_items/part-<token>-00000.parquet, _manifest.json
```

### 12. Serving: ClickHouse, Catalog & Agent Tools (`serving/`)

**Tenancy.** One ClickHouse database per tenant (`atlas_t_<slug>_<hash>`) and one read-only user per tenant (`agent_<slug>_<hash>`, password derived from `ATLAS_AGENT_SECRET`). The name is a readable slug plus a hash of the *exact* tenant id, so ids that differ only by case or punctuation (`acme-corp`, `acme_corp`, `Acme-Corp`) can never share a database or a user. The database enforces the boundary: the user is read-only, resource-limited (execution time, rows read, result rows, memory), and is granted `SELECT` only on the **non-PII columns** of its own tables plus its rollups and join views. A query that names a PII column fails in the database, not only in the validator.

**Loading** (`scripts/load_clickhouse.py`): for every dataset with an approved contract and a successful Silver output, build a staging table from the contract, insert the Silver rows, and swap it in atomically (`EXCHANGE TABLES`). Silver publishes full snapshots, so a rebuild is always correct and also absorbs new columns, widened types and incompatible changes. The datasets come from each tenant's current snapshots and the data from the Silver output of that snapshot. A dataset is skipped when the Silver run that published its files and its contract are unchanged (Silver always writes the same manifest key, so the run id is what tells a republished dataset from an unchanged one); datasets without an approved contract are held, not served; one failing dataset does not stop the others.

**Generic Gold.** For datasets with a temporal column and measures: daily rollups (`r_<dataset>_daily`, plus by up to three category columns) and join views (`j_<child>__<parent>`) from the inferred relationships, both PII-free, capped per tenant.

**Semantic catalog** (`serving/catalog.py`, `scripts/build_catalog.py`): per tenant tables, columns (type, role, unit, range, top values, PII flag, synonyms, `assumed` when a role was a low-confidence call), join paths and rollup metrics. Descriptions and synonyms are rule-based drafts that a person can override. A new version is stored only when contracts or edits change.

**Retrieval** (`serving/retrieval.py`): returns the small slice of the catalog a question needs (tables, columns, category-value matches, join paths with intermediate tables, assumptions). The `Retriever` interface lets an embedding retriever replace the lexical one later.

**Agent tools** (`serving/agent_tools.py`): `get_catalog_slice(question)`, `run_sql(sql)`, `sample_values(table, column)`. The tenant comes from the authenticated `TenantContext`, never from a tool argument. Results are length-capped, control characters stripped, and marked untrusted. Database errors are not leaked to the model. Every call is audited per tenant.

**SQL guard** (`serving/sql_guard.py`): exactly one read-only `SELECT` over catalog objects; rejects other databases and `system.*`, file / URL / remote table functions, `SETTINGS` / `FORMAT` / `INTO`, restricted columns (and `SELECT *` where restricted columns exist), and adds or clamps `LIMIT`. It is one layer; the database grants are the real boundary.

**Evaluation** (`serving/evaluation.py`, `scripts/evaluate_serving.py`): generated questions (row counts, sums, counts by category, monthly trends) answered from ClickHouse and by independent SQL on the Silver data, reported as accuracy per tenant.

```bash
python3 scripts/load_clickhouse.py --tenant tenant_001            # or --all-tenants, --force
python3 scripts/build_catalog.py --tenant tenant_001 [--overrides catalog_edits.json]
python3 scripts/ask_catalog.py --tenant tenant_001 "total revenue by status"
python3 scripts/ask_catalog.py --tenant tenant_001 --sql "SELECT status, count() FROM orders GROUP BY status"
python3 scripts/evaluate_serving.py --tenant tenant_001 --min-accuracy 1.0
```

### 13. Apache Spark

PySpark 4.1.0 with Java 21 on the host (`openjdk-17-jre-headless` in the Airflow image). Local execution uses loopback driver settings (`SPARK_LOCAL_IP=127.0.0.1`). Spark 4 runs with ANSI mode on, so the engine uses `try_cast` for contract typing.

### 14. Airflow

DAG `atlas_bronze_pipeline`:

```text
stage_uploads >> ingest_bronze >> bronze_validation >> persist_validation_report >> silver_gate
  >> build_contracts >> silver_transform >> silver_validation
  >> load_clickhouse >> refresh_catalog >> evaluate_serving
```

`stage_uploads` closes upload sessions that were never completed and copies each dataset's newest completed upload into the landing zone; `build_contracts` classifies every tenant and refreshes contracts (new or risky ones stay `proposed` until approved); `silver_transform` runs with `ATLAS_USE_CONTRACTS=1`; `load_clickhouse` serves only approved datasets; `refresh_catalog` and `evaluate_serving` close the loop. The DAG starts from files already in the landing zone (`ATLAS_LANDING_DIR`, default `data/landing`); it never generates data, and an empty landing zone fails the run instead of passing it silently. `atlas_foundation_test` remains for standalone checks. The e-commerce demo seeder is optional and lives in `examples/ecommerce/`.

## Project Structure

```text
atlas-data-platform/
├── api/                       # upload API (FastAPI): auth.py (JWT), app.py (routes)
├── examples/ecommerce/        # OPTIONAL demo: synthetic tenants, domain pack, seed DAG (never imported by production code)
├── migrations/                # Alembic: env.py, versions/0001 baseline, 0002 identity, 0003 upload sessions, 0004 current snapshot
├── ingestion/
│   ├── identity.py            # snapshot fingerprint (pure; shared by ingestion and Silver)
│   ├── ingestors/landing.py   # discovery, file gate, sniffing, raw-faithful conversion
│   ├── ingestors/file_types.py  # supported types and a cheap content check, shared with the API
│   ├── uploads/storage.py     # S3 operations for presigned uploads (presign, verify, copy, download)
│   ├── profiling/profiler.py  # column profiles and type inference
│   ├── profiling/privacy.py   # PII detectors and default-deny value retention
│   ├── classification/classifier.py   # roles, keys, relationships, table kinds
│   └── contracts/
│       ├── builder.py         # contract + generated rules, overrides, rule promotion
│       └── policy.py          # diff, stabilisation, auto-approve / hold decisions
├── transform/silver/
│   ├── config.py, pipeline.py, quality.py, reader.py, writer.py
│   ├── schema_registry.py, schema_resolver.py
│   ├── engine/                # spec, compiler, contract_spec, ordering
│   ├── packs/                 # named domain packs (none ship by default)
│   └── transformations/       # legacy per-dataset code (kept for ATLAS_SILVER_ENGINE=legacy and regression)
├── serving/
│   ├── ddl.py                 # ClickHouse DDL, rollups, join views, grants, collision-free tenant names
│   ├── loader.py, clickhouse_client.py
│   ├── catalog.py, retrieval.py
│   ├── sql_guard.py, agent_tools.py, evaluation.py
├── quality/bronze/            # Bronze validation engine
├── orchestration/dags/        # Airflow DAGs
├── scripts/
│   ├── migrate_metadata.py, init_metadata.py   # schema migrations; metadata access helpers
│   ├── identity_repository.py, upload_sessions.py   # tenants/artifacts/snapshots (and moving the current one); presigned upload sessions
│   ├── snapshot_reader.py     # the one place that says what a dataset's current data is (snapshot, manifest, profile, Silver output)
│   ├── create_tenant.py, upload_file.py, stage_uploads.py   # operator, reference client, DAG staging step
│   ├── ingest_bronze.py, verify_bronze.py, verify_manifest.py
│   ├── classify_bronze.py, resolve_contracts.py, scrub_profiles.py
│   ├── run_silver.py
│   ├── load_clickhouse.py, build_catalog.py, evaluate_serving.py, ask_catalog.py
│   └── test_s3.py             # manual S3 smoke script (not a test; writes to storage)
├── tests/                     # see Tests
├── infra/airflow/Dockerfile, infra/api/Dockerfile (+ requirements.txt)
├── docs/                      # architecture overview and ADR; implementation-progress.md is an old log, this README is current
├── docker-compose.yml, alembic.ini
├── requirements.txt, requirements-dev.txt
└── README.md
```

## Running Locally

### Prerequisites

- Docker and Docker Compose
- Python 3.10+ (the test suite was run on 3.12)
- Java 21 (for local Spark execution)

### Environment Variables

Create a `.env` file:

```env
POSTGRES_PASSWORD=your_password
CLICKHOUSE_PASSWORD=your_password

MINIO_ROOT_USER=your_access_key
MINIO_ROOT_PASSWORD=your_secret_key

# Derives each tenant's ClickHouse agent password (HMAC); keep it secret and stable
ATLAS_AGENT_SECRET=long_random_string

AIRFLOW_UID=50000
AIRFLOW_ADMIN_USERNAME=admin
AIRFLOW_ADMIN_PASSWORD=your_airflow_password
AIRFLOW_ADMIN_EMAIL=admin@example.com

# Upload API: it refuses to start without a complete auth configuration
ATLAS_JWT_ISSUER=https://idp.example.com/
ATLAS_JWT_AUDIENCE=atlas-api
ATLAS_JWT_JWKS_URL=https://idp.example.com/.well-known/jwks.json
# development only, instead of the JWKS URL (32+ random bytes):  ATLAS_JWT_SECRET=...
```

Optional settings (the upload API's own variables are listed under *Upload API*):

| Variable | Default | Effect |
|---|---|---|
| `ATLAS_LANDING_DIR` | `data/landing` | Landing zone root (`<root>/tenant_id=<id>/<file>`) |
| `ATLAS_MAX_FILE_MB`, `ATLAS_MAX_COLUMNS`, `ATLAS_MAX_ROWS` | 1024 / 2000 / 100000000 | File gate limits (`ATLAS_MAX_FILE_MB` also caps uploads) |
| `ATLAS_PROFILE` | `1` | `0` skips profiling at ingestion |
| `ATLAS_DOMAIN_PACK` | *(empty)* | Optional domain pack: a name in `transform/silver/packs/` or a YAML path. Empty/`none` = no pack |
| `ATLAS_SILVER_ENGINE` | `engine` | `legacy` uses the original name-keyed transformations |
| `ATLAS_USE_CONTRACTS` | `0` | `1` makes Silver use approved contracts **and skip** any dataset that has neither an approved contract nor a pack (`SKIPPED_NO_CONTRACT` in the run report; the run fails if nothing could be processed). The Airflow DAG sets it |
| `ATLAS_CREATE_PII_USER` | `0` | `1` also creates a PII-capable ClickHouse user per tenant |

### Start Infrastructure

```bash
docker compose up -d --build
docker compose ps
```

### Step by step (one tenant)

```bash
set -a; source .env; set +a
python3 scripts/migrate_metadata.py                   # create / migrate metadata tables (Alembic)

# Get files in, either way:
#  A. through the upload API (see "Upload API": create the tenant, upload with a token, then stage)
python3 scripts/create_tenant.py acme --name "Acme"   # prints the UUID for the token's tenant_id claim
ATLAS_TOKEN=<jwt> python3 scripts/upload_file.py --dataset orders orders.csv
python3 scripts/stage_uploads.py                      # (the DAG does this as its first task)
#  B. or put files in data/landing/tenant_id=<id>/  -- for the e-commerce demo:
#   python3 examples/ecommerce/generate_data.py && export ATLAS_LANDING_DIR=examples/ecommerce/landing

python3 scripts/ingest_bronze.py                      # land -> Bronze, artifacts + snapshots, profile every column
python3 scripts/verify_bronze.py --persist            # Bronze validation

python3 scripts/classify_bronze.py --tenant tenant_001
python3 scripts/resolve_contracts.py --tenant tenant_001
python3 scripts/resolve_contracts.py --tenant tenant_001 --review
python3 scripts/resolve_contracts.py --tenant tenant_001 --approve-all --by you   # synthetic data only

ATLAS_USE_CONTRACTS=1 SPARK_LOCAL_IP=127.0.0.1 python3 scripts/run_silver.py --mode all

python3 scripts/load_clickhouse.py --tenant tenant_001
python3 scripts/build_catalog.py --tenant tenant_001
python3 scripts/evaluate_serving.py --tenant tenant_001
```

For a real tenant, review the proposed contracts (`--review`), fix anything wrong with `--overrides`, then approve each dataset. After that, new files for the same tenant flow through automatically and only risky changes wait for a person.

### Tests

```bash
pip install -r requirements-dev.txt

python3 -m pytest tests -q          # about five minutes, most of it Spark
```

Run one test process at a time: several Spark JVMs in parallel exhaust memory. A quick subset that needs no Spark:

```bash
python3 -m pytest tests/test_upload_api.py tests/test_upload_auth.py tests/test_identity_model.py \
  tests/test_metadata_migrations.py tests/test_embedded_postgres.py tests/test_privacy_default_deny.py \
  tests/test_profiler.py tests/test_landing_ingestion.py tests/test_serving.py -q
```

The tests that need a real engine use `pgserver` (PostgreSQL), `chdb` (ClickHouse) and `moto` (an S3 server) and skip themselves when those are missing. `tests/test_airflow_dag.py` needs Airflow: `pip install "apache-airflow==2.10.5" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt`, then point `AIRFLOW_HOME` at an empty scratch directory and run `airflow db migrate` once. Airflow pins SQLAlchemy 1.4, which is why the migration tests are worth running in that environment too (the Airflow containers use it). To include the live DB/S3 tests set `POSTGRES_PASSWORD` / `MINIO_ROOT_USER` / `S3_ENDPOINT_URL=http://localhost:9000`. Inside the Airflow container:

```bash
docker exec atlas-airflow-scheduler python -m unittest discover -s /opt/airflow/tests -v
```

| Test module | Covers |
|---|---|
| `test_upload_api` | The whole upload flow against a real PostgreSQL and a real S3 server over HTTP: tenant isolation, validation, sha256/size/content checks, the content swap after verification, expiry, staging, and ingestion of an uploaded file |
| `test_upload_auth` | JWT verification: valid tokens, expiry, issuer/audience, `alg=none`, algorithm confusion, tenant claim, scope, configuration errors |
| `test_current_snapshot` | The current-snapshot pointer and migration `0004` on a real PostgreSQL: backfill of an existing database, exact downgrade, A to B to A through real ingestion, a refused file, every reader following the pointer, stale serving output, evaluation refusing a lagging ClickHouse |
| `test_snapshot_silver` | Silver records each output's snapshot, skips unchanged content, and rebuilds (does not reuse a record for) earlier content whose files were replaced |
| `test_identity_model`, `test_metadata_migrations` | Artifacts, snapshots, composite-FK isolation, immutability, backfill; the Alembic baseline equals the old DDL exactly, in-place upgrade, concurrent upgrades, downgrade |
| `test_embedded_postgres` | Metadata, ingest-to-catalog flow (with artifacts and snapshots), contract rules, audit and `scrub_profiles.py` on a real PostgreSQL |
| `test_privacy_default_deny` | No raw sensitive value survives in a stored profile; detectors; legacy-profile scrubbing |
| `test_landing_ingestion` | File gate, encodings, delimiters, Excel sheets, JSON, Parquet, name cleaning, ingest/skip/reject flow |
| `test_profiler` | Type inference, patterns, dates, flags, PII handling |
| `test_production_isolation` | Production code never imports the demo; an empty landing zone fails the run |
| `test_tenant_identifiers` | Collision-free ClickHouse database and user names |
| `test_contract_foreign_keys`, `test_silver_contract_fk_pipeline` | Inferred foreign keys reach the engine for arbitrary dataset names |
| `test_contract_is_the_schema`, `test_domain_pack_opt_in` | No built-in schema by dataset name; packs are opt-in; datasets without a contract are skipped in contract mode |
| `test_silver_text_bronze` | Silver from all-text Bronze equals Silver from the old typed Bronze |
| `test_silver_engine` | Pack equals legacy counts on all tenants; a contract alone drives a new dataset |
| `test_serving` | DDL, grants, catalog, retrieval, SQL-guard red team, agent tools, loader (fake ClickHouse), evaluation |
| `test_embedded_clickhouse` | Loader, swap, rollups, views, guard SQL and evaluation on a real ClickHouse engine |
| `test_silver_*`, `test_bronze_*`, `test_airflow_dag`, `test_spark_smoke` | Per-dataset Silver rules, idempotency, schema evolution, tenant isolation, Bronze validation, DAG structure, Spark |

### Access Services

| Service | URL |
|---|---|
| Upload API | http://localhost:8000 (`/healthz`, `/readyz`) |
| Airflow | http://localhost:8080 |
| S3 API | http://localhost:9000 |
| S3 Console | http://localhost:9001 |
| ClickHouse HTTP | http://localhost:8123 |
| PostgreSQL | localhost:5432 |

## Status and Known Gaps

**Verified by automated tests** (over 260 of them): landing and Bronze conversion, profiling and the privacy policy, classification, contracts, the Silver engine (including exact parity with the legacy transformations on the synthetic tenants), the serving layer, the Alembic migrations, the identity model and the upload API.

The riskiest parts have been run against **real engines**:

- **PostgreSQL 16** (bundled `pgserver`; the compose file pins 17): the migrations (the baseline matches the old DDL exactly; in-place upgrade of a pre-Alembic database keeps its data; concurrent upgrades from five processes; downgrade), the identity model and its triggers and composite foreign keys, upload sessions, and the full ingest, profile, classify, contract, catalog and audit flow across the three synthetic tenants. The migrations were run on both SQLAlchemy 2.x with psycopg 3 and the SQLAlchemy 1.4 with psycopg2 that the Airflow image pins.
- **ClickHouse** (embedded `chdb` 4.5, ClickHouse 26.x): table DDL, loading, the atomic `EXCHANGE TABLES` swap, daily rollups, join views, skip-if-unchanged, the SQL produced by the guard, and the evaluation harness (ClickHouse answers equal independent DuckDB answers).
- **S3 over HTTP** (`moto` server, not MinIO): real multipart presigned-POST uploads, ETag-pinned reads and copies, content-addressed storage.
- **Airflow 2.10.5**: the DAG structure tests ran on a real install.

**Still not verified:**

- Anything inside **Docker**: no `docker compose up`, no image build (including the new `atlas-api` image), no run against MinIO. `moto` does not enforce presigned-POST policies, so that S3 itself rejects a wrong size or content type is unproven here (the API re-checks both when the upload is completed, and the policy it generates is tested).
- **ClickHouse users and column grants** are only syntax-checked by the embedded engine (it has no access management): confirm on a real server that an agent user is denied PII columns and other tenants' databases. Nothing has run against ClickHouse 25.8, the pinned version.
- The **Airflow DAG has never run end to end**.
- **JWT**: RS256 with a PEM key and HS256 are tested, and JWKS only through a stand-in client; nothing has been tried against a real identity provider.

**Not implemented:**

- Silver keeps **one published version per dataset**, replaced in place, so there is no time travel: going back to earlier content rebuilds it, and while Silver has not caught up with a dataset's current snapshot the previous data is served marked `STALE` rather than withdrawn. The text `tenant_id` columns of the older tables are not yet UUIDs.
- A table format with atomic snapshots (Delta Lake or Iceberg): Bronze and Silver are written by a custom writer with its own manifests.
- The serving loader reads each dataset's Silver Parquet into memory in one piece (`serving/loader.py`), so very large datasets need batched reading.
- Upload verification runs inside the `complete` request (a background verifier fed by S3 events would remove that limit); no per-tenant quota or request rate limit beyond the pending-upload cap; CORS and lifecycle rules for the upload bucket are documented, not applied.
- Malware scanning; header-row detection for files with preamble lines.
- Semantic fields in contracts (aggregation, grain, event time): Gold rollups still assume numeric columns are summable and dates are event dates.
- Composite primary keys as join targets; automatic pack matching by contract similarity (packs are chosen by dataset name).
- Incremental / upsert loading (Silver publishes full snapshots, ClickHouse rebuilds and swaps).
- Embedding-based retrieval (Qdrant or pgvector) and LLM-drafted descriptions and synonyms; the interfaces exist, the lexical retriever and rule-based drafts are what runs today.
- Production hardening (security review, monitoring, CI, deployment) is out of scope for now.

**Behaviour to know:** an approved contract is required before a dataset is served, and in the DAG before it is processed; the first contract of every dataset waits for a review. Learned value sets are only kept for single-word categorical columns (see *Column Profiling*). JSON numbers land in their normalised form (`2.50` becomes `2.5`). A quarantined row shows `NULL` for the value that failed to cast, not the original text.

## Roadmap

- [x] Infrastructure foundation, synthetic multi-tenant data, S3-compatible storage.
- [x] Bronze ingestion, manifest, checksum idempotency, tenant isolation metadata.
- [x] Metadata-driven Bronze validation engine.
- [x] Airflow orchestration with run-scoped validation and fail-closed Silver gate.
- [x] Silver cleaning, standardization, quarantine and PySpark transformations.
- [x] Landing zone with file gate, multi-format raw-faithful Bronze.
- [x] Column profiling and value-based type inference.
- [x] Column-role classification, key and relationship inference.
- [x] Versioned contracts with an approval policy.
- [x] Generic Silver engine with contract-driven datasets and an opt-in domain pack.
- [x] ClickHouse loader, generic Gold, semantic catalog, guarded agent tools, evaluation harness.
- [x] Serving and metadata verified on real engines (embedded ClickHouse, PostgreSQL).
- [x] Demo data and the e-commerce pack moved out of production code; an empty landing zone fails loudly.
- [x] No behaviour keyed by dataset name: contract foreign keys fixed, no built-in schemas, packs opt-in, datasets without a contract skipped.
- [x] Collision-free tenant database and user names in ClickHouse.
- [x] Default-deny privacy for stored profiles, with a scrub tool for old ones.
- [x] Alembic migrations for the metadata database.
- [x] Identity model: tenant, logical dataset, immutable artifact, snapshot.
- [x] Authenticated upload API with presigned uploads and server-side verification.
- [x] Classification, contracts, the catalog and serving read from the dataset's current snapshot; stale data is flagged, and a loader bug that never refreshed ClickHouse after Silver republished a dataset is fixed.
- [ ] Delta Lake or Iceberg instead of the custom file-manifest writer (this also gives Silver versions per snapshot); batched reads in the serving loader.
- [ ] Contract semantic fields (aggregation, grain, event time) and rollups only from approved semantics; reviewer-approved value lists for multi-word categories.
- [ ] Live end-to-end run: Docker rebuild, Airflow DAG, MinIO and ClickHouse users/grants verified on real servers.
- [ ] Background upload verification, storage quotas and rate limits.
- [ ] Embedding retrieval and LLM-drafted catalog text.
- [ ] Incremental loading.
- [ ] Unified structured and unstructured retrieval.
- [ ] Housekeeping: archive `docs/implementation-progress.md`, turn `scripts/test_s3.py` into a real health check.

## Design Principles

- Multi-tenancy and tenant isolation, enforced by the database where it matters.
- The tenant is established by authentication, never by a name in a request or a path.
- Immutable, raw-faithful Bronze; typing and cleaning happen in Silver.
- Nothing about a tenant's schema is hardcoded; behaviour comes from contracts and opt-in domain packs.
- Raw values are default-deny: keep what is provably safe, and statistics for the rest.
- Evidence over guesses: every inferred role, key and join carries its evidence and confidence.
- Auto-approve low-risk change, hold risky change for a person.
- Verify what the caller sends, then freeze it: uploads are re-read, hashed and stored under their content hash.
- Idempotent, content-addressed ingestion and loading.
- Separation of ingestion, transformation and serving.
- Reproducible local development environment.

---

**Atlas Data Platform** — Building the data foundation for Atlas AI.
