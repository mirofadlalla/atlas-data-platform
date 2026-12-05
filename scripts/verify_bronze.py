"""CLI entrypoint for metadata-driven Bronze layer validation."""

import argparse
import os
from pathlib import Path
import sys
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from quality.bronze.config import ValidationConfig  # noqa: E402
from quality.bronze.manifest_repository import ManifestRepository  # noqa: E402
from quality.bronze.validation_engine import validate_ingestion  # noqa: E402
from quality.bronze.validation_report import ValidationReport  # noqa: E402


def resolve_run_id(
    explicit_run_id: Optional[str],
    repo: ManifestRepository,
) -> str:
    if explicit_run_id:
        return explicit_run_id
    env_run_id = os.getenv("ATLAS_RUN_ID") or os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
    if env_run_id:
        return env_run_id
    latest = repo.get_latest_run_id()
    if not latest:
        raise RuntimeError("No ingestion runs found in ingestion_runs.")
    return latest


def print_report_summary(report: ValidationReport) -> None:
    print(f"Validation Run ID : {report.validation_run_id}")
    print(f"Ingestion Run ID  : {report.run_id}")
    print(f"Expected Files    : {report.expected_files}")
    print(f"Actual Files      : {report.actual_files}")
    print(f"Validated Files   : {report.validated_files}")
    print(f"Missing Files     : {len(report.missing_files)}")
    print(f"Unexpected Files  : {len(report.unexpected_files)}")
    print(f"Duplicate Regs    : {len(report.duplicate_registrations)}")
    print(f"Total Rows        : {report.total_rows}")
    print(f"Status            : {report.status}\n")

    for fr in report.file_results:
        schema_status = fr.schema_result.status if fr.schema_result else "SKIPPED"
        print(
            f"{fr.status} | {fr.tenant_id} | {fr.dataset} | "
            f"{fr.actual_row_count} rows | schema={schema_status}"
        )
        for failure in fr.failed_checks:
            print(f"   - [{failure.check_name}] {failure.message}")

    for failure in report.failed_checks:
        print(f"RUN CHECK FAILED | [{failure.check_name}] {failure.message}")


def main(
    run_id: Optional[str] = None,
    persist: bool = False,
    attempt_number: Optional[int] = None,
    output_json: Optional[Path] = None,
    fail_on_error: bool = True,
) -> ValidationReport:
    config = ValidationConfig.from_env()
    repo = ManifestRepository(config=config)
    target_run_id = resolve_run_id(run_id, repo)
    attempt = (
        attempt_number
        if attempt_number is not None
        else int(os.getenv("AIRFLOW_CTX_TRY_NUMBER", "1"))
    )

    report = validate_ingestion(
        run_id=target_run_id,
        config=config,
        manifest_repo=repo,
        persist_report=persist,
        attempt_number=attempt,
    )

    print_report_summary(report)

    if output_json is not None:
        output_json.parent.mkdir(parents=True, exist_ok=True)
        output_json.write_text(report.to_json(), encoding="utf-8")
        print(str(output_json))

    if fail_on_error and report.status != "PASSED":
        raise SystemExit(1)

    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run metadata-driven Bronze validation.")
    parser.add_argument("--run-id", default=None, help="Ingestion run_id to validate.")
    parser.add_argument(
        "--persist",
        action="store_true",
        help="Persist validation report to PostgreSQL validation_runs/validation_results.",
    )
    parser.add_argument(
        "--attempt-number",
        type=int,
        default=None,
        help="Attempt number for idempotent persistence.",
    )
    parser.add_argument(
        "--output-json",
        type=Path,
        default=None,
        help="Optional path to write structured JSON validation report.",
    )
    parser.add_argument(
        "--no-fail-on-error",
        action="store_true",
        help="Exit 0 even if validation status is FAILED (useful when downstream gate handles failure).",
    )
    args = parser.parse_args()
    main(
        run_id=args.run_id,
        persist=args.persist,
        attempt_number=args.attempt_number,
        output_json=args.output_json,
        fail_on_error=not args.no_fail_on_error,
    )
