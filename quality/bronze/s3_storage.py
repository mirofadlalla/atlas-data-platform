"""S3 / MinIO storage adapter for Bronze file discovery and safe downloading."""

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from quality.bronze.config import ValidationConfig


@dataclass(frozen=True)
class S3ObjectInfo:
    """Metadata for an object discovered in S3/MinIO."""

    key: str
    size: int
    etag: str


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest of a local file without loading it all in memory."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class S3Storage:
    """Paginated S3 discovery and collision-safe download helper."""

    def __init__(
        self,
        config: Optional[ValidationConfig] = None,
        client: Optional[Any] = None,
    ):
        self.config = config or ValidationConfig.from_env()
        self._client = client

    @property
    def client(self) -> Any:
        if self._client is None:
            boto_config = Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 5, "mode": "standard"},
                connect_timeout=10,
                read_timeout=60,
            )
            self._client = boto3.client(
                "s3",
                endpoint_url=self.config.s3_endpoint_url,
                aws_access_key_id=os.environ["MINIO_ROOT_USER"],
                aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
                region_name=self.config.s3_region,
                config=boto_config,
            )
        return self._client

    def list_objects(self, prefixes: Iterable[str]) -> Dict[str, S3ObjectInfo]:
        """List objects across one or more S3 prefixes using pagination."""
        discovered: Dict[str, S3ObjectInfo] = {}
        paginator = self.client.get_paginator("list_objects_v2")
        unique_prefixes = sorted({p for p in prefixes if p})

        for prefix in unique_prefixes:
            pages = paginator.paginate(
                Bucket=self.config.bucket,
                Prefix=prefix,
                PaginationConfig={"PageSize": self.config.s3_page_size},
            )
            for page in pages:
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    if key.endswith("/"):
                        continue
                    discovered[key] = S3ObjectInfo(
                        key=key,
                        size=int(obj.get("Size", 0)),
                        etag=str(obj.get("ETag", "")).strip('"'),
                    )
        return discovered

    def head_object(self, key: str) -> Optional[S3ObjectInfo]:
        """Inspect a single S3 object without listing, returning None if absent."""
        try:
            resp = self.client.head_object(Bucket=self.config.bucket, Key=key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise
        return S3ObjectInfo(
            key=key,
            size=int(resp.get("ContentLength", 0)),
            etag=str(resp.get("ETag", "")).strip('"'),
        )

    def download_to_temp(self, key: str, temp_root: Path) -> Path:
        """Download an S3 object to a collision-safe local path inside temp_root."""
        key_hash = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
        filename = Path(key).name or "object.parquet"
        local_dir = temp_root / key_hash
        local_dir.mkdir(parents=True, exist_ok=True)
        local_path = local_dir / filename
        self.client.download_file(self.config.bucket, key, str(local_path))
        return local_path
