"""Presigned upload sessions: create, verify, stage.

An upload goes through four states, and each step re-checks the one before it instead of trusting it:

1. ``create_upload``  validates what the caller declares (dataset, file name, size, optional sha256),
   stores it, and returns a presigned POST that S3 itself restricts to that key, content type and
   exact size.
2. The caller uploads straight to S3. Nothing about this step is trusted.
3. ``complete_upload`` reads the object back: size, first bytes against the extension, and the sha256
   (streamed; compared with the declared one when given). The object is then copied to a
   content-addressed key ``artifacts/<tenant>/<sha256>`` only if it is still the same version, and
   the temporary key is deleted, so the caller can no longer change what was verified. Only then is the
   immutable artifact registered.
4. ``stage_completed_uploads`` copies the newest completed upload of each dataset into the landing
   zone, where the existing ingestion picks it up.

Every function takes the tenant UUID (from the verified token), never a tenant name from the request.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re
from pathlib import Path
from typing import Any, Dict, List, Optional
import uuid

from identity_repository import ensure_logical_dataset, register_artifact_in_transaction
from ingestion.ingestors.file_types import CONTENT_TYPES, head_problem, unsupported_reason
from ingestion.uploads.storage import ObjectChanged, UploadStorage
from init_metadata import get_connection

DATASET_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$")
TENANT_DIR_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MAX_FILENAME = 255


# --------------------------------------------------------------------------- errors
class UploadError(Exception):
    status = 400
    code = "upload_error"

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class ValidationFailed(UploadError):
    status, code = 422, "validation_failed"


class UploadRejected(UploadError):
    status, code = 422, "upload_rejected"


class NotFound(UploadError):
    status, code = 404, "not_found"


class NotUploadedYet(UploadError):
    status, code = 409, "not_uploaded"


class Gone(UploadError):
    status, code = 410, "upload_expired"


class TenantInactive(UploadError):
    status, code = 403, "tenant_inactive"


class TooManyPending(UploadError):
    status, code = 429, "too_many_pending_uploads"


@dataclass(frozen=True)
class UploadPolicy:
    max_bytes: int = 1024 * 1024 * 1024
    url_ttl_seconds: int = 900
    max_pending: int = 50
    complete_grace_seconds: int = 60    # a complete call may arrive just after the URL expired

    @classmethod
    def from_env(cls) -> "UploadPolicy":
        import os

        defaults = cls()
        return cls(
            max_bytes=int(float(os.getenv("ATLAS_MAX_FILE_MB", defaults.max_bytes / 1048576)) * 1048576),
            url_ttl_seconds=int(os.getenv("ATLAS_UPLOAD_URL_TTL_SECONDS", defaults.url_ttl_seconds)),
            max_pending=int(os.getenv("ATLAS_MAX_PENDING_UPLOADS", defaults.max_pending)),
        )


def _now() -> datetime:
    return datetime.now(timezone.utc)


def clean_filename(raw: str) -> str:
    """A display label only: no path, no control characters. It is never used to build a storage path."""
    name = re.split(r"[\\/]", raw or "")[-1]
    name = "".join(ch for ch in name if ch.isprintable()).strip()
    if not name or name in {".", ".."}:
        raise ValidationFailed("filename is required")
    if len(name) > MAX_FILENAME:
        raise ValidationFailed(f"filename is longer than {MAX_FILENAME} characters")
    return name


# --------------------------------------------------------------------------- create
def create_upload(
    storage: UploadStorage,
    policy: UploadPolicy,
    *,
    tenant_uuid: str,
    subject: str,
    dataset: str,
    filename: str,
    size_bytes: int,
    sha256: Optional[str] = None,
) -> Dict[str, Any]:
    if not DATASET_RE.match(dataset or ""):
        raise ValidationFailed("dataset must be 1-63 characters: letters, digits, '_' or '-', starting with a letter or digit")
    filename = clean_filename(filename)
    suffix = Path(filename).suffix.lower()
    reason = unsupported_reason(suffix)
    if reason:
        raise ValidationFailed(reason)
    if not isinstance(size_bytes, int) or isinstance(size_bytes, bool) or size_bytes <= 0:
        raise ValidationFailed("size_bytes must be a positive integer")
    if size_bytes > policy.max_bytes:
        raise ValidationFailed(f"file is {size_bytes} bytes, over the {policy.max_bytes} byte limit")
    if sha256 is not None:
        sha256 = sha256.strip().lower()
        if not SHA256_RE.match(sha256):
            raise ValidationFailed("sha256 must be 64 hexadecimal characters")

    content_type = CONTENT_TYPES[suffix]
    session_id = str(uuid.uuid4())
    key = f"uploads/{tenant_uuid}/{session_id}"
    expires_at = _now() + timedelta(seconds=policy.url_ttl_seconds)

    with get_connection() as conn, conn.cursor() as cur:
        _require_active_tenant(cur, tenant_uuid)
        cur.execute(
            "SELECT count(*) FROM upload_sessions WHERE tenant_uuid = %s AND status = 'pending' AND expires_at > NOW()",
            (tenant_uuid,),
        )
        if cur.fetchone()[0] >= policy.max_pending:
            raise TooManyPending(f"more than {policy.max_pending} uploads are waiting to be completed")
        dataset_id = ensure_logical_dataset(cur, tenant_uuid, dataset)
        cur.execute(
            """
            INSERT INTO upload_sessions (
                id, tenant_uuid, logical_dataset_id, requested_filename, declared_size_bytes, declared_sha256,
                content_type, s3_bucket, s3_key, created_by, expires_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (session_id, tenant_uuid, dataset_id, filename, size_bytes, sha256, content_type,
             storage.settings.bucket, key, subject, expires_at),
        )
        post = storage.presign_post(key, content_type, size_bytes, policy.url_ttl_seconds)

    return {
        "upload_id": session_id,
        "dataset": dataset,
        "upload": {"method": "POST", "url": post["url"], "fields": post["fields"]},
        "expires_at": expires_at.isoformat(),
        "size_bytes": size_bytes,
        "content_type": content_type,
    }


def _require_active_tenant(cur, tenant_uuid: str) -> None:
    cur.execute("SELECT status FROM tenants WHERE id = %s", (tenant_uuid,))
    row = cur.fetchone()
    if row is None or row[0] != "active":
        raise TenantInactive("this tenant does not exist or is suspended")


# --------------------------------------------------------------------------- complete
def complete_upload(storage: UploadStorage, policy: UploadPolicy, *, tenant_uuid: str, upload_id: str) -> Dict[str, Any]:
    try:
        uuid.UUID(upload_id)
    except ValueError:
        raise NotFound("upload not found")
    failure: Optional[UploadError] = None
    result: Optional[Dict[str, Any]] = None

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT s.status, s.requested_filename, s.declared_size_bytes, s.declared_sha256, s.content_type,
                   s.s3_key, s.expires_at, s.created_by, s.logical_dataset_id, d.name, s.artifact_id, s.error_message
            FROM upload_sessions s JOIN logical_datasets d ON d.id = s.logical_dataset_id
            WHERE s.id = %s AND s.tenant_uuid = %s
            FOR UPDATE OF s
            """,
            (upload_id, tenant_uuid),
        )
        row = cur.fetchone()
        if row is None:
            raise NotFound("upload not found")   # also what another tenant's id looks like
        (status, filename, declared_size, declared_sha, content_type, key, expires_at, created_by,
         dataset_id, dataset, artifact_id, error_message) = row

        if status in {"completed", "staged", "superseded"}:
            return _summary(upload_id, status, dataset, artifact_id, duplicate=None)
        if status == "rejected":
            raise UploadRejected(error_message or "upload was rejected")
        if status == "expired" or _now() > expires_at + timedelta(seconds=policy.complete_grace_seconds):
            cur.execute("UPDATE upload_sessions SET status = 'expired' WHERE id = %s", (upload_id,))
            failure = Gone("the upload window has closed; request a new upload")
            _delete_quietly(storage, key)
        else:
            _require_active_tenant(cur, tenant_uuid)
            head = storage.head(key)
            if head is None:
                raise NotUploadedYet("no file has been uploaded to this session yet")

            reason = _verify(storage, key, head, filename, declared_size, declared_sha)
            digest = None
            if isinstance(reason, tuple):
                digest, reason = reason
            if reason is None:
                dest_key = f"artifacts/{tenant_uuid}/{digest}"
                try:
                    if not storage.exists(dest_key):
                        storage.copy_if_match(key, dest_key, head.etag)
                except ObjectChanged:
                    reason = "the uploaded object changed while it was being verified"
            if reason is None:
                artifact = register_artifact_in_transaction(
                    cur, tenant_uuid, dataset_id, filename, digest, head.size,
                    media_type=content_type, storage_key=f"s3://{storage.settings.bucket}/{dest_key}", uploaded_by=created_by,
                )
                cur.execute(
                    "UPDATE upload_sessions SET status = 'completed', artifact_id = %s, completed_at = NOW() WHERE id = %s",
                    (artifact.id, upload_id),
                )
                _delete_quietly(storage, key)
                result = _summary(upload_id, "completed", dataset, artifact.id, duplicate=not artifact.created)
                result.update({"sha256": digest, "size_bytes": head.size})
            else:
                cur.execute(
                    "UPDATE upload_sessions SET status = 'rejected', error_message = %s WHERE id = %s",
                    (reason, upload_id),
                )
                _delete_quietly(storage, key)
                failure = UploadRejected(reason)

    if failure:
        raise failure
    return result


def _verify(storage: UploadStorage, key: str, head, filename: str, declared_size: int, declared_sha: Optional[str]):
    """``None``-reason tuple ``(digest, None)`` when the object is acceptable, else a reason string."""
    if head.size != declared_size:
        return f"uploaded {head.size} bytes but {declared_size} were declared"
    problem = head_problem(Path(filename).suffix, storage.read_head(key))
    if problem:
        return problem
    try:
        digest, size = storage.hash_object(key, head.etag)
    except ObjectChanged:
        return "the uploaded object changed while it was being verified"
    if size != head.size:
        return "the uploaded object changed while it was being verified"
    if declared_sha and digest != declared_sha:
        return "the uploaded content does not match the declared sha256"
    return digest, None


def _delete_quietly(storage: UploadStorage, key: str) -> None:
    try:
        storage.delete(key)
    except Exception:   # a leftover temporary object is cleaned up by the bucket lifecycle rule
        pass


def _summary(upload_id: str, status: str, dataset: str, artifact_id: Optional[Any], duplicate: Optional[bool]) -> Dict[str, Any]:
    out = {"upload_id": upload_id, "status": status, "dataset": dataset,
           "artifact_id": str(artifact_id) if artifact_id else None}
    if duplicate is not None:
        out["duplicate"] = duplicate
    return out


# --------------------------------------------------------------------------- read
def get_upload(*, tenant_uuid: str, upload_id: str) -> Dict[str, Any]:
    try:
        uuid.UUID(upload_id)
    except ValueError:
        raise NotFound("upload not found")
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT s.status, d.name, s.artifact_id, s.requested_filename, s.declared_size_bytes,
                   s.created_at, s.expires_at, s.completed_at, s.error_message
            FROM upload_sessions s JOIN logical_datasets d ON d.id = s.logical_dataset_id
            WHERE s.id = %s AND s.tenant_uuid = %s
            """,
            (upload_id, tenant_uuid),
        )
        row = cur.fetchone()
    if row is None:
        raise NotFound("upload not found")
    status, dataset, artifact_id, filename, size, created, expires, completed, error = row
    return {
        "upload_id": upload_id, "status": status, "dataset": dataset,
        "artifact_id": str(artifact_id) if artifact_id else None, "filename": filename, "size_bytes": size,
        "created_at": created.isoformat(), "expires_at": expires.isoformat(),
        "completed_at": completed.isoformat() if completed else None, "error": error,
    }


# --------------------------------------------------------------------------- housekeeping and staging
def expire_stale_sessions(storage: UploadStorage, policy: UploadPolicy) -> int:
    """Close pending sessions whose window has passed and delete anything they left in S3."""
    cutoff = _now() - timedelta(seconds=policy.complete_grace_seconds)
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id, s3_key FROM upload_sessions WHERE status = 'pending' AND expires_at < %s FOR UPDATE SKIP LOCKED",
            (cutoff,),
        )
        stale = cur.fetchall()
        for session_id, key in stale:
            cur.execute("UPDATE upload_sessions SET status = 'expired' WHERE id = %s", (session_id,))
            _delete_quietly(storage, key)
    return len(stale)


def stage_completed_uploads(storage: UploadStorage, landing_dir: Path) -> List[Dict[str, str]]:
    """Put the newest completed upload of every dataset into the landing zone; older ones are superseded.

    The file lands at ``<landing>/tenant_id=<external id>/<dataset><extension>``, exactly where a
    hand-placed file would be, so ingestion needs no special case.
    """
    staged: List[Dict[str, str]] = []
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT s.id, t.external_id, d.name, s.requested_filename, a.storage_key, s.tenant_uuid, s.logical_dataset_id
            FROM upload_sessions s
            JOIN tenants t ON t.id = s.tenant_uuid
            JOIN logical_datasets d ON d.id = s.logical_dataset_id
            JOIN upload_artifacts a ON a.id = s.artifact_id
            WHERE s.status = 'completed'
            ORDER BY s.tenant_uuid, s.logical_dataset_id, s.completed_at, s.created_at
            FOR UPDATE OF s
            """
        )
        newest: Dict[Any, Any] = {}
        older: List[Any] = []
        for row in cur.fetchall():
            group = (row[5], row[6])
            if group in newest:
                older.append(newest[group][0])
            newest[group] = row
        for session_id in older:
            cur.execute("UPDATE upload_sessions SET status = 'superseded' WHERE id = %s", (session_id,))

        for session_id, tenant_external_id, dataset, filename, storage_key, _, _ in newest.values():
            if not TENANT_DIR_RE.match(tenant_external_id):
                print(f"SKIPPED | {tenant_external_id}/{dataset} | tenant id is not safe as a folder name")
                continue
            if not storage_key or not storage_key.startswith(f"s3://{storage.settings.bucket}/"):
                print(f"SKIPPED | {tenant_external_id}/{dataset} | artifact has no stored object")
                continue
            key = storage_key[len(f"s3://{storage.settings.bucket}/"):]
            target = landing_dir / f"tenant_id={tenant_external_id}" / f"{dataset}{Path(filename).suffix.lower()}"
            storage.download(key, target)
            cur.execute("UPDATE upload_sessions SET status = 'staged', staged_at = NOW() WHERE id = %s", (session_id,))
            staged.append({"tenant": tenant_external_id, "dataset": dataset, "path": str(target)})
    return staged
