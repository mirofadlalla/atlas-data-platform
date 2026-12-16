# E-commerce demo (optional)

Synthetic data for three tenants (customers, products, orders, order items, returns), with
schema drift and injected data-quality problems. It exists to demo the platform and to give the
test suite a realistic fixture. **Nothing in production imports this folder**
(`tests/test_production_isolation.py` enforces that).

## Run the demo locally

```bash
python examples/ecommerce/generate_data.py            # writes examples/ecommerce/landing/ (git-ignored)
export ATLAS_LANDING_DIR=examples/ecommerce/landing
python scripts/ingest_bronze.py
```

The synthetic data is generic CSV; the pack below is what adds the e-commerce rules (FK checks, price/quantity ranges, status values). Enable it with:

```bash
export ATLAS_DOMAIN_PACK=examples/ecommerce/packs/ecommerce.yaml
```

`--output-dir <path>` writes somewhere else. Output is deterministic (seed 42, fixed reference date).

## Run the demo in Docker

`./examples` is mounted read-only at `/opt/airflow/examples`. Either seed the landing zone by hand:

```bash
docker compose exec airflow-scheduler \
  python /opt/airflow/examples/ecommerce/generate_data.py --output-dir /opt/airflow/data/landing
```

or copy `examples/ecommerce/airflow/atlas_demo_seed_dag.py` into `orchestration/dags/` and trigger
`atlas_demo_ecommerce_seed`. Add `ATLAS_DOMAIN_PACK=/opt/airflow/examples/ecommerce/packs/ecommerce.yaml` to `.env` (compose passes it through `env_file`) to enable the demo rules, then trigger `atlas_bronze_pipeline`. Remove the files from
`data/landing/` afterwards if you do not want the demo tenants mixed with real uploads.
