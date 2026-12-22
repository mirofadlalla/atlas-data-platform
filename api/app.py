"""FastAPI application: presigned uploads.

Run with ``uvicorn --factory api.app:create_app``. Configuration errors stop the service at startup.

    POST /v1/datasets/{dataset}/uploads   ask to upload a file; returns a presigned POST for S3
    POST /v1/uploads/{id}/complete        after uploading: verify the object and register the artifact
    GET  /v1/uploads/{id}                 status
    GET  /healthz, /readyz
"""

from __future__ import annotations

import logging
from pathlib import Path
import sys
from typing import Optional

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT, ROOT / "scripts"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from fastapi import Depends, FastAPI, Header, Request   # noqa: E402
from fastapi.middleware.cors import CORSMiddleware   # noqa: E402
from fastapi.responses import JSONResponse   # noqa: E402
from pydantic import BaseModel, StrictInt, StrictStr   # noqa: E402

import upload_sessions   # noqa: E402
from api.auth import AuthError, Authenticator, AuthSettings, Principal   # noqa: E402
from ingestion.uploads.storage import UploadStorage, UploadStorageSettings   # noqa: E402
from init_metadata import get_connection   # noqa: E402

log = logging.getLogger("atlas.api")


class CreateUploadRequest(BaseModel):
    filename: StrictStr
    size_bytes: StrictInt
    sha256: Optional[StrictStr] = None


def _error(status: int, code: str, message: str, headers: Optional[dict] = None) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status, headers=headers)


def create_app(
    authenticator: Optional[Authenticator] = None,
    storage: Optional[UploadStorage] = None,
    policy: Optional[upload_sessions.UploadPolicy] = None,
) -> FastAPI:
    authenticator = authenticator or Authenticator(AuthSettings.from_env())
    storage = storage or UploadStorage(UploadStorageSettings.from_env())
    policy = policy or upload_sessions.UploadPolicy.from_env()

    import os

    if os.getenv("ATLAS_ENSURE_UPLOAD_BUCKET", "0") == "1":   # convenience for development; provision it in production
        storage.ensure_bucket()

    app = FastAPI(title="Atlas upload API", version="1", docs_url=None, redoc_url=None)

    origins = [o.strip() for o in os.getenv("ATLAS_API_CORS_ORIGINS", "").split(",") if o.strip()]
    if origins:
        app.add_middleware(
            CORSMiddleware, allow_origins=origins, allow_methods=["GET", "POST"],
            allow_headers=["Authorization", "Content-Type"], max_age=600,
        )

    @app.exception_handler(AuthError)
    async def auth_error(_: Request, exc: AuthError):
        headers = {"WWW-Authenticate": "Bearer"} if exc.status == 401 else None
        return _error(exc.status, exc.code, exc.message, headers)

    @app.exception_handler(upload_sessions.UploadError)
    async def upload_error(_: Request, exc: upload_sessions.UploadError):
        return _error(exc.status, exc.code, exc.message)

    def principal(authorization: Optional[str] = Header(default=None)) -> Principal:
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise AuthError(401, "missing_token", "send an 'Authorization: Bearer <token>' header")
        return authenticator.verify(token.strip())

    @app.post("/v1/datasets/{dataset}/uploads", status_code=201)
    def create_upload(dataset: str, body: CreateUploadRequest, who: Principal = Depends(principal)):
        result = upload_sessions.create_upload(
            storage, policy, tenant_uuid=who.tenant_uuid, subject=who.subject, dataset=dataset,
            filename=body.filename, size_bytes=body.size_bytes, sha256=body.sha256,
        )
        log.info("upload.created tenant=%s subject=%s dataset=%s upload=%s size=%s",
                 who.tenant_uuid, who.subject, dataset, result["upload_id"], body.size_bytes)
        return result

    @app.post("/v1/uploads/{upload_id}/complete")
    def complete_upload(upload_id: str, who: Principal = Depends(principal)):
        result = upload_sessions.complete_upload(storage, policy, tenant_uuid=who.tenant_uuid, upload_id=upload_id)
        log.info("upload.completed tenant=%s subject=%s upload=%s status=%s duplicate=%s",
                 who.tenant_uuid, who.subject, upload_id, result["status"], result.get("duplicate"))
        return result

    @app.get("/v1/uploads/{upload_id}")
    def get_upload(upload_id: str, who: Principal = Depends(principal)):
        return upload_sessions.get_upload(tenant_uuid=who.tenant_uuid, upload_id=upload_id)

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz():
        try:
            with get_connection() as conn, conn.cursor() as cur:
                cur.execute("SELECT to_regclass('upload_sessions') IS NOT NULL")
                ready = cur.fetchone()[0]
        except Exception as exc:
            return _error(503, "not_ready", f"database unavailable ({type(exc).__name__})")
        return {"status": "ready"} if ready else _error(503, "not_ready", "metadata schema is not migrated (run scripts/migrate_metadata.py)")

    return app
