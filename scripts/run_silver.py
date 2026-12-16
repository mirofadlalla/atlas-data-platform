"""CLI entrypoint for executing and validating the Silver data layer."""

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from quality.bronze.manifest_repository import ManifestRepository  # noqa: E402
from transform.silver.config import SilverConfig  # noqa: E402
from transform.silver.pipeline import SilverPipeline  # noqa: E402


def resolve_run_id(explicit_run_id: Optional[str], repo: ManifestRepository) -> str:
    if explicit_run_id:
        return explicit_run_id
    env_run_id = os.getenv("ATLAS_RUN_ID") or os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
    if env_run_id:
        return env_run_id
    latest = repo.get_latest_run_id()
    if not latest:
        raise RuntimeError("No ingestion runs found in ingestion_runs.")
    return latest


def main(
    run_id: Optional[str] = None,
    mode: str = "all",
    tenant_id: Optional[str] = None,
    attempt_number: Optional[int] = None,
    force: bool = False,
    output_json: Optional[Path] = None,
) -> None:
    config = SilverConfig.from_env()
    repo = ManifestRepository(config=config.to_validation_config())
    target_run_id = resolve_run_id(run_id, repo)
    attempt = (
        attempt_number
        if attempt_number is not None
        else int(os.getenv("AIRFLOW_CTX_TRY_NUMBER", "1"))
    )

    contract_provider = None
    use_contracts = os.getenv("ATLAS_USE_CONTRACTS", "0") == "1"
    if use_contracts:
        # Approved dataset contracts add typing and learned rules, and define rules for datasets with no pack.
        from init_metadata import get_approved_contract

        def contract_provider(tenant, dataset):
            row = get_approved_contract(tenant, dataset)
            return row["contract"] if row else None

    pipeline = SilverPipeline(
        config=config,
        manifest_repo=repo,
        contract_provider=contract_provider,
        require_contract=use_contracts,  # contract mode: an undefined dataset is skipped, not guessed
    )
    result_payload = {}

    if mode in {"transform", "all"}:
        report = pipeline.run(
            ingestion_run_id=target_run_id,
            attempt_number=attempt,
            tenant_filter=tenant_id,
            force=force,
        )
        result_payload["transform"] = report.to_dict()
        print(
            f"SILVER TRANSFORM | status={report.status} | "
            f"input={report.total_input_rows} | accepted={report.total_accepted_rows} | "
            f"rejected={report.total_rejected_rows} | dedup={report.total_deduplicated_rows} | "
            f"cleaned={report.total_cleaned_rows}"
        )
        for ds in report.dataset_summaries:
            print(
                f"  {ds.status:7s} | {ds.tenant_id} | {ds.dataset} | "
                f"in={ds.input_rows} acc={ds.accepted_rows} rej={ds.rejected_rows} "
                f"dedup={ds.deduplicated_rows} clean={ds.cleaned_rows} "
                f"schema_v={ds.schema_version}"
            )

    if mode in {"validate", "all"}:
        val_summary = pipeline.validate_silver_run(target_run_id)
        result_payload["validation"] = val_summary
        print(
            f"SILVER VALIDATION | status={val_summary['status']} | "
            f"datasets={val_summary['verified_datasets']} | "
            f"cleaned_rows={val_summary['total_cleaned_rows']} | "
            f"rejected_rows={val_summary['total_rejected_rows']}"
        )

    if output_json is not None:
        output_json.parent.mkdir(parents=True, exist_ok=True)
        output_json.write_text(
            json.dumps(result_payload, indent=2, default=str),
            encoding="utf-8",
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Silver transformations and validation.")
    parser.add_argument("--run-id", default=None, help="Bronze ingestion run_id.")
    parser.add_argument(
        "--mode",
        choices=["transform", "validate", "all"],
        default="all",
        help="Execution mode.",
    )
    parser.add_argument("--tenant-id", default=None, help="Optional single tenant filter.")
    parser.add_argument("--attempt-number", type=int, default=None, help="Attempt number.")
    parser.add_argument("--force", action="store_true", help="Reprocess even if unchanged.")
    parser.add_argument("--output-json", type=Path, default=None, help="Optional summary JSON.")
    args = parser.parse_args()
    main(
        run_id=args.run_id,
        mode=args.mode,
        tenant_id=args.tenant_id,
        attempt_number=args.attempt_number,
        force=args.force,
        output_json=args.output_json,
    )
