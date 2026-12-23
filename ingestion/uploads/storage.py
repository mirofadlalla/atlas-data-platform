"""S3 operations for presigned uploads.

Two clients are used on purpose. Objects are read and copied through the *internal* endpoint
(``S3_ENDPOINT_URL``, e.g. ``http://minio:9000``), but a presigned URL is only valid for the host it
was signed for, and the caller is outside the cluster: presigning uses ``ATLAS_S3_PUBLIC_ENDPOINT_URL``.

Credentials should belong to a service account limited to the upload bucket. The MinIO root user is
accepted as a fallback for local development only.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import tempfile
from typing import Any, Dict, Optional, Tuple

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

CHUNK = 1024 * 1024


class ObjectChanged(Exception):
    """The object was replaced while it was being verified or copied."""


@dataclass(frozen=True)
class ObjectInfo:
    size: int
    etag: str


@dataclass(frozen=True)
class UploadStorageSettings:
    bucket: str = "atlas-uploads"
    endpoint_url: Optional[str] = None
    public_endpoint_url: Optional[str] = None # The public endpoint URL is used for presigned URLs, which must match the host that will access them. If not provided, it defaults to the internal endpoint URL.
    region: str = "us-east-1"
    access_key: str = ""
    secret_key: str = ""

    @classmethod
    def from_env(cls) -> "UploadStorageSettings":
        endpoint = os.getenv("S3_ENDPOINT_URL")
        return cls(
            bucket=os.getenv("ATLAS_UPLOAD_BUCKET", "atlas-uploads"),
            endpoint_url=endpoint,
            public_endpoint_url=os.getenv("ATLAS_S3_PUBLIC_ENDPOINT_URL") or endpoint,
            region=os.getenv("S3_REGION", "us-east-1"),
            access_key=os.getenv("ATLAS_UPLOAD_S3_ACCESS_KEY") or os.environ["MINIO_ROOT_USER"],
            secret_key=os.getenv("ATLAS_UPLOAD_S3_SECRET_KEY") or os.environ["MINIO_ROOT_PASSWORD"],
        )


def _is_missing(error: ClientError) -> bool:
    return error.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}


def _is_precondition_failed(error: ClientError) -> bool:
    return error.response.get("Error", {}).get("Code") in {"412", "PreconditionFailed"}


class UploadStorage:
    def __init__(self, settings: UploadStorageSettings, client: Any = None, presign_client: Any = None):
        self.settings = settings
        self._client = client
        self._presign_client = presign_client

    def _make_client(self, endpoint_url: Optional[str]) -> Any:
        return boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=self.settings.access_key,
            aws_secret_access_key=self.settings.secret_key,
            region_name=self.settings.region,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 5, "mode": "standard"},
                connect_timeout=10,
                read_timeout=60,
            ),
        )

    @property
    def client(self) -> Any:
        if self._client is None:
            self._client = self._make_client(self.settings.endpoint_url)
        return self._client

    @property
    def presign_client(self) -> Any:
        if self._presign_client is None:
            self._presign_client = self._make_client(self.settings.public_endpoint_url)
        return self._presign_client

    # ------------------------------------------------------------------ presigning
    def presign_post(self, key: str, content_type: str, size_bytes: int, expires_in: int) -> Dict[str, Any]:
        """A presigned POST that S3 itself holds to: this exact key, this content type, this exact size.

        (A presigned PUT cannot limit the size; a POST policy can.)
        """
        return self.presign_client.generate_presigned_post(
            Bucket=self.settings.bucket,
            Key=key,
            Fields={"Content-Type": content_type},
            Conditions=[
                {"Content-Type": content_type},
                ["content-length-range", size_bytes, size_bytes],
            ],
            ExpiresIn=expires_in,
        )

    # ------------------------------------------------------------------ reading
    def head(self, key: str) -> Optional[ObjectInfo]:
        try:
            response = self.client.head_object(Bucket=self.settings.bucket, Key=key)
        except ClientError as exc:
            if _is_missing(exc):
                return None
            raise
        return ObjectInfo(size=int(response["ContentLength"]), etag=response["ETag"])

    def exists(self, key: str) -> bool:
        return self.head(key) is not None

    def read_head(self, key: str, nbytes: int = 8192) -> bytes:
        response = self.client.get_object(Bucket=self.settings.bucket, Key=key, Range=f"bytes=0-{nbytes - 1}")
        return response["Body"].read()

    def hash_object(self, key: str, etag: str) -> Tuple[str, int]:
        """sha256 and size of the object, streamed. Fails with ObjectChanged if it is not the ``etag`` version."""
        try:
            response = self.client.get_object(Bucket=self.settings.bucket, Key=key, IfMatch=etag)
        except ClientError as exc:
            if _is_precondition_failed(exc):
                raise ObjectChanged(key) from exc
            raise
        digest, size = hashlib.sha256(), 0
        for chunk in response["Body"].iter_chunks(CHUNK):
            digest.update(chunk)
            size += len(chunk)
        return digest.hexdigest(), size

    def download(self, key: str, destination: Path) -> None:
        """Download to ``destination`` atomically (a half-written file is never visible)."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=destination.parent, prefix=f".{destination.name}.")
        try:
            with os.fdopen(fd, "wb") as handle:
                response = self.client.get_object(Bucket=self.settings.bucket, Key=key)
                for chunk in response["Body"].iter_chunks(CHUNK):
                    handle.write(chunk)
            os.replace(tmp_name, destination)
        except BaseException:
            Path(tmp_name).unlink(missing_ok=True)
            raise

    # ------------------------------------------------------------------ writing
    def copy_if_match(self, source_key: str, destination_key: str, etag: str) -> None:
        """Server-side copy that fails with ObjectChanged unless the source is still the ``etag`` version."""
        current = self.head(source_key)
        if current is None or current.etag != etag:
            raise ObjectChanged(source_key)
        try:
            self.client.copy_object(
                Bucket=self.settings.bucket,
                Key=destination_key,
                CopySource={"Bucket": self.settings.bucket, "Key": source_key},
                CopySourceIfMatch=etag,
                MetadataDirective="REPLACE",
                ContentType="application/octet-stream",
            )
        except ClientError as exc:
            if _is_precondition_failed(exc):
                raise ObjectChanged(source_key) from exc
            raise

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.settings.bucket, Key=key)

    def ensure_bucket(self) -> None:
        try:
            self.client.head_bucket(Bucket=self.settings.bucket)
        except ClientError:
            self.client.create_bucket(Bucket=self.settings.bucket)
