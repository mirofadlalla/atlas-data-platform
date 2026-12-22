"""Presigned uploads end to end: real PostgreSQL (pgserver), a real S3 server over HTTP (moto), the real app.

The upload itself is a genuine multipart form POST to the URL and fields the API returns.
"""

import base64
import hashlib
import itertools
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time
import unittest
from unittest import mock
import uuid

import httpx
import jwt

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR), str(PROJECT_ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

from embedded_engines import HAS_PGSERVER  # noqa: E402

try:
    from moto.server import ThreadedMotoServer
    HAS_MOTO = True
except ImportError:   # pragma: no cover
    HAS_MOTO = False

SECRET = "t" * 40
ISSUER, AUDIENCE = "https://idp.test/", "atlas-api"
_TEST_NUMBER = itertools.count(1)   # moto keeps its buckets for the whole process, so names must never repeat
CSV = b"order_id,amount\n" + b"".join(f"O{i},{i}.50\n".encode() for i in range(30))


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@unittest.skipUnless(HAS_PGSERVER and HAS_MOTO, "pgserver and moto are required")
class UploadApiCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import pgserver

        cls.pg = pgserver.get_server(tempfile.mkdtemp(prefix="pg_api_"), cleanup_mode="delete")
        cls.host = cls.pg.get_uri().split("host=")[1]
        port = free_port()
        cls.s3_server = ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
        cls.s3_server.start()
        cls.endpoint = f"http://127.0.0.1:{port}"

    @classmethod
    def tearDownClass(cls):
        cls.s3_server.stop()
        cls.pg.cleanup()

    def setUp(self):
        import psycopg

        n = next(_TEST_NUMBER)
        db, self.bucket = f"api_{n}", f"uploads-{n}"
        with psycopg.connect(host=self.host, dbname="postgres", user="postgres", autocommit=True) as c:
            c.execute(f"CREATE DATABASE {db}")
        env = {
            "POSTGRES_HOST": self.host, "POSTGRES_PORT": "5432", "POSTGRES_DB": db, "POSTGRES_USER": "postgres",
            "POSTGRES_PASSWORD": "", "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
            "MINIO_ROOT_USER": "test", "MINIO_ROOT_PASSWORD": "test",
        }
        patcher = mock.patch.dict(os.environ, env)
        patcher.start()
        self.addCleanup(patcher.stop)

        import init_metadata
        import upload_sessions
        from api.app import create_app
        from api.auth import Authenticator, AuthSettings
        from fastapi.testclient import TestClient
        from ingestion.uploads.storage import UploadStorage, UploadStorageSettings

        init_metadata.ensure_manifest_table()
        self.im, self.us = init_metadata, upload_sessions
        self.storage = UploadStorage(UploadStorageSettings(
            bucket=self.bucket, endpoint_url=self.endpoint, public_endpoint_url=self.endpoint, access_key="test", secret_key="test"))
        self.storage.ensure_bucket()
        self.policy = upload_sessions.UploadPolicy(max_bytes=10_000, url_ttl_seconds=900, max_pending=3)
        auth = Authenticator(AuthSettings(issuer=ISSUER, audience=AUDIENCE, algorithms=("HS256",), secret=SECRET))
        self.make_client(auth)
        self.tenant = self.new_tenant("acme")

    def make_client(self, auth, storage=None):
        from api.app import create_app
        from fastapi.testclient import TestClient

        self.client = TestClient(create_app(auth, storage or self.storage, self.policy))
        self.auth = auth

    # ------------------------------------------------------------------ helpers
    def new_tenant(self, external_id, status=None):
        import create_tenant

        return create_tenant.upsert_tenant(external_id, status=status)

    def token(self, tenant=None, **override):
        claims = {"iss": ISSUER, "aud": AUDIENCE, "sub": "alice", "tenant_id": tenant or self.tenant,
                  "scope": "atlas:upload", "exp": int(time.time()) + 600}
        claims.update(override)
        return jwt.encode({k: v for k, v in claims.items() if v is not None}, SECRET, algorithm="HS256")

    def headers(self, tenant=None, **override):
        return {"Authorization": f"Bearer {self.token(tenant, **override)}"}

    def create(self, dataset="orders", filename="orders.csv", data=CSV, size=None, with_sha=True, tenant=None, **extra):
        body = {"filename": filename, "size_bytes": len(data) if size is None else size}
        if with_sha:
            body["sha256"] = sha(data)
        body.update(extra)
        return self.client.post(f"/v1/datasets/{dataset}/uploads", json=body, headers=self.headers(tenant))

    def put(self, ticket, data=CSV):
        """What a browser or curl does: a multipart form POST straight to S3 with the returned fields."""
        up = ticket["upload"]
        return httpx.post(up["url"], data=up["fields"], files={"file": ("ignored", data)}, timeout=30)

    def complete(self, upload_id, tenant=None):
        return self.client.post(f"/v1/uploads/{upload_id}/complete", headers=self.headers(tenant))

    def upload_all(self, dataset="orders", filename="orders.csv", data=CSV, tenant=None):
        created = self.create(dataset, filename, data, tenant=tenant)
        self.assertEqual(created.status_code, 201, created.text)
        ticket = created.json()
        self.assertLess(self.put(ticket, data).status_code, 300)
        return ticket, self.complete(ticket["upload_id"], tenant)

    def sql(self, query, params=None):
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall() if cur.description else None

    def keys(self, prefix):
        resp = self.storage.client.list_objects_v2(Bucket=self.bucket, Prefix=prefix)
        return sorted(o["Key"] for o in resp.get("Contents", []))


class TestHappyPath(UploadApiCase):
    def test_upload_complete_creates_a_content_addressed_immutable_artifact(self):
        ticket, done = self.upload_all()
        self.assertEqual(done.status_code, 200, done.text)
        body = done.json()
        self.assertEqual((body["status"], body["duplicate"], body["sha256"], body["size_bytes"]),
                         ("completed", False, sha(CSV), len(CSV)))

        artifact_key = f"artifacts/{self.tenant}/{sha(CSV)}"
        self.assertEqual(self.keys("artifacts/"), [artifact_key])
        self.assertEqual(self.keys("uploads/"), [], "the temporary upload key must be gone")
        self.assertEqual(self.storage.client.get_object(Bucket=self.bucket, Key=artifact_key)["Body"].read(), CSV)
        row = self.sql("SELECT display_filename, content_checksum, size_bytes, storage_key, uploaded_by, media_type "
                       "FROM upload_artifacts WHERE id = %s", (body["artifact_id"],))[0]
        self.assertEqual(row, ("orders.csv", sha(CSV), len(CSV), f"s3://{self.bucket}/{artifact_key}", "alice", "text/csv"))

    def test_status_endpoint_and_idempotent_complete(self):
        ticket, done = self.upload_all()
        again = self.complete(ticket["upload_id"])
        self.assertEqual(again.status_code, 200)
        self.assertEqual(again.json()["artifact_id"], done.json()["artifact_id"])
        status = self.client.get(f"/v1/uploads/{ticket['upload_id']}", headers=self.headers()).json()
        self.assertEqual((status["status"], status["dataset"], status["filename"]), ("completed", "orders", "orders.csv"))

    def test_the_same_content_again_is_a_duplicate_of_the_same_artifact(self):
        _, first = self.upload_all(filename="orders.csv")
        _, second = self.upload_all(filename="orders final (copy).csv")
        self.assertTrue(second.json()["duplicate"])
        self.assertEqual(second.json()["artifact_id"], first.json()["artifact_id"])
        self.assertEqual(len(self.keys("artifacts/")), 1)
        self.assertEqual(self.sql("SELECT display_filename FROM upload_artifacts"), [("orders.csv",)])

    def test_the_presigned_policy_pins_key_type_and_exact_size(self):
        created = self.create().json()
        fields = created["upload"]["fields"]
        policy = json.loads(base64.b64decode(fields["policy"]))
        conditions = policy["conditions"]
        self.assertIn({"bucket": self.bucket}, conditions)
        self.assertIn({"key": fields["key"]}, conditions)
        self.assertIn({"Content-Type": "text/csv"}, conditions)
        self.assertIn(["content-length-range", len(CSV), len(CSV)], conditions)
        self.assertTrue(fields["key"].startswith(f"uploads/{self.tenant}/"))

    def test_the_file_name_never_reaches_the_storage_key(self):
        created = self.create(filename="../../etc/passwd.csv").json()
        self.assertNotIn("passwd", created["upload"]["fields"]["key"])
        self.assertEqual(self.sql("SELECT requested_filename FROM upload_sessions"), [("passwd.csv",)])


class TestAuthorisation(UploadApiCase):
    def test_missing_malformed_and_invalid_tokens_are_401(self):
        url = "/v1/datasets/orders/uploads"
        body = {"filename": "o.csv", "size_bytes": 5}
        for headers in ({}, {"Authorization": "Basic abc"}, {"Authorization": "Bearer"}, {"Authorization": "Bearer junk"}):
            with self.subTest(headers=headers):
                r = self.client.post(url, json=body, headers=headers)
                self.assertEqual(r.status_code, 401)
                self.assertEqual(r.headers["www-authenticate"], "Bearer")
        self.assertEqual(self.client.post(url, json=body, headers=self.headers(exp=int(time.time()) - 999)).status_code, 401)

    def test_a_token_without_the_upload_scope_is_403(self):
        r = self.client.post("/v1/datasets/orders/uploads", json={"filename": "o.csv", "size_bytes": 5},
                             headers=self.headers(scope="read:only"))
        self.assertEqual((r.status_code, r.json()["error"]["code"]), (403, "insufficient_scope"))

    def test_unknown_and_suspended_tenants_cannot_upload(self):
        unknown = str(uuid.uuid4())
        self.assertEqual(self.create(tenant=unknown).status_code, 403)
        self.new_tenant("acme", status="suspended")
        r = self.create()
        self.assertEqual((r.status_code, r.json()["error"]["code"]), (403, "tenant_inactive"))
        self.new_tenant("acme", status="active")
        self.assertEqual(self.create().status_code, 201)

    def test_the_tenant_is_taken_from_the_token_and_nothing_in_the_request_can_override_it(self):
        other = self.new_tenant("globex")
        r = self.create(tenant_id=other, tenant=self.tenant)    # extra body field naming another tenant
        self.assertEqual(r.status_code, 201)
        self.assertEqual(self.sql("SELECT tenant_uuid::text FROM upload_sessions"), [(self.tenant,)])

    def test_another_tenant_cannot_see_or_complete_an_upload(self):
        other = self.new_tenant("globex")
        ticket = self.create().json()
        self.put(ticket)
        for call in (lambda: self.complete(ticket["upload_id"], tenant=other),
                     lambda: self.client.get(f"/v1/uploads/{ticket['upload_id']}", headers=self.headers(other))):
            r = call()
            self.assertEqual(r.status_code, 404)     # not 403: the id's existence is not revealed
        self.assertEqual(self.sql("SELECT status FROM upload_sessions"), [("pending",)])
        self.assertEqual(self.complete(ticket["upload_id"]).status_code, 200)

    def test_same_content_in_two_tenants_is_two_artifacts_and_two_objects(self):
        other = self.new_tenant("globex")
        _, a = self.upload_all()
        _, b = self.upload_all(tenant=other)
        self.assertNotEqual(a.json()["artifact_id"], b.json()["artifact_id"])
        self.assertEqual(len(self.keys("artifacts/")), 2)


class TestRequestValidation(UploadApiCase):
    def test_bad_dataset_names(self):
        for name in ("a b", "a.b", "-lead", "x" * 64, "ünï", "a;b", "%2e%2e"):
            with self.subTest(dataset=name):
                self.assertEqual(self.create(dataset=name).status_code, 422)

    def test_unsupported_types_and_archives(self):
        for filename, text in (("run.exe", "unsupported"), ("data.zip", "archives"), ("noextension", "unsupported")):
            with self.subTest(filename=filename):
                r = self.create(filename=filename)
                self.assertEqual(r.status_code, 422)
                self.assertIn(text, r.json()["error"]["message"])

    def test_sizes(self):
        for size in (0, -1, self.policy.max_bytes + 1):
            with self.subTest(size=size):
                self.assertEqual(self.create(size=size).status_code, 422)
        self.assertEqual(self.client.post("/v1/datasets/o/uploads", headers=self.headers(),
                                          json={"filename": "o.csv", "size_bytes": True}).status_code, 422)
        self.assertEqual(self.client.post("/v1/datasets/o/uploads", headers=self.headers(),
                                          json={"filename": "o.csv", "size_bytes": "5"}).status_code, 422)

    def test_bad_sha256(self):
        self.assertEqual(self.create(sha256="xyz", with_sha=False).status_code, 422)

    def test_at_most_n_pending_uploads_per_tenant(self):
        for _ in range(self.policy.max_pending):
            self.assertEqual(self.create().status_code, 201)
        r = self.create()
        self.assertEqual((r.status_code, r.json()["error"]["code"]), (429, "too_many_pending_uploads"))
        other = self.new_tenant("globex")
        self.assertEqual(self.create(tenant=other).status_code, 201)


class TestVerificationAtCompletion(UploadApiCase):
    def assert_rejected(self, ticket, message_part):
        r = self.complete(ticket["upload_id"])
        self.assertEqual((r.status_code, r.json()["error"]["code"]), (422, "upload_rejected"), r.text)
        self.assertIn(message_part, r.json()["error"]["message"])
        self.assertEqual(self.keys("uploads/"), [], "a rejected object must not be left behind")
        self.assertEqual(self.keys("artifacts/"), [])
        self.assertEqual(self.sql("SELECT status FROM upload_sessions"), [("rejected",)])
        self.assertEqual(self.sql("SELECT count(*) FROM upload_artifacts"), [(0,)])
        again = self.complete(ticket["upload_id"])           # a rejection is final
        self.assertEqual(again.status_code, 422)

    def test_content_that_does_not_match_the_declared_sha256(self):
        ticket = self.create().json()
        self.put(ticket, CSV.replace(b"O1,", b"O9,"))        # same size, different bytes
        self.assert_rejected(ticket, "sha256")

    def test_size_that_differs_from_the_declared_size(self):
        # No sha256 is declared, so only the size check can catch this. (S3 would refuse it through the
        # policy; the object is put directly to prove the API does not rely on that alone.)
        ticket = self.create(with_sha=False).json()
        self.storage.client.put_object(Bucket=self.bucket, Key=ticket["upload"]["fields"]["key"], Body=CSV + b"x")
        self.assert_rejected(ticket, "bytes but")

    def test_content_that_contradicts_the_extension(self):
        xlsx_like_text = self.create(filename="orders.xlsx", data=CSV).json()
        self.put(xlsx_like_text)
        self.assert_rejected(xlsx_like_text, "Excel")
        self.sql("DELETE FROM upload_sessions")
        zip_as_csv = self.create(data=b"PK\x03\x04" + b"0" * 40).json()
        self.put(zip_as_csv, b"PK\x03\x04" + b"0" * 40)
        self.assert_rejected(zip_as_csv, "binary")

    def test_complete_before_the_upload_is_a_retryable_409(self):
        ticket = self.create().json()
        r = self.complete(ticket["upload_id"])
        self.assertEqual((r.status_code, r.json()["error"]["code"]), (409, "not_uploaded"))
        self.put(ticket)
        self.assertEqual(self.complete(ticket["upload_id"]).status_code, 200)

    def test_an_upload_past_its_window_is_gone_and_its_object_deleted(self):
        ticket = self.create().json()
        self.put(ticket)
        self.sql("UPDATE upload_sessions SET expires_at = NOW() - interval '1 hour'")
        r = self.complete(ticket["upload_id"])
        self.assertEqual((r.status_code, r.json()["error"]["code"]), (410, "upload_expired"))
        self.assertEqual(self.keys("uploads/"), [])
        self.assertEqual(self.sql("SELECT status FROM upload_sessions"), [("expired",)])

    def test_replacing_the_object_during_verification_is_caught(self):
        """The caller still holds a valid presigned POST; it must not be able to swap content after the hash."""
        storage, bucket = self.storage, self.bucket

        class Swapping(type(self.storage)):
            def hash_object(self, key, etag):
                result = super().hash_object(key, etag)
                storage.client.put_object(Bucket=bucket, Key=key, Body=b"order_id,amount\nEVIL,1\n" + b"x" * (len(CSV) - 24))
                return result

        self.make_client(self.auth, Swapping(self.storage.settings))
        ticket = self.create().json()
        self.put(ticket)
        self.assert_rejected(ticket, "changed")

    def test_complete_with_a_garbage_id(self):
        self.assertEqual(self.client.post("/v1/uploads/not-a-uuid/complete", headers=self.headers()).status_code, 404)
        self.assertEqual(self.complete(str(uuid.uuid4())).status_code, 404)


class TestReferenceClient(UploadApiCase):
    def test_the_cli_client_runs_the_whole_flow_and_reports_failures(self):
        import upload_file

        with tempfile.TemporaryDirectory() as tmp:
            good = Path(tmp) / "My Orders.csv"
            good.write_bytes(CSV)
            result = upload_file.upload_file(self.client, self.token(), "orders", good)
            self.assertEqual((result["status"], result["duplicate"]), ("completed", False))
            again = upload_file.upload_file(self.client, self.token(), "orders", good)
            self.assertTrue(again["duplicate"])

            bad = Path(tmp) / "tool.exe"
            bad.write_bytes(b"MZ")
            with self.assertRaisesRegex(upload_file.UploadFailed, "unsupported file type"):
                upload_file.upload_file(self.client, self.token(), "orders", bad)
            with self.assertRaisesRegex(upload_file.UploadFailed, "invalid_token"):
                upload_file.upload_file(self.client, "junk", "orders", good)


class TestStorageGuards(UploadApiCase):
    """Each guard on its own, so that the layers cannot hide one another's removal."""

    def put_object(self, key, body):
        return self.storage.client.put_object(Bucket=self.bucket, Key=key, Body=body)["ETag"]

    def test_hashing_is_pinned_to_the_etag_that_was_checked(self):
        from ingestion.uploads.storage import ObjectChanged

        etag = self.put_object("uploads/x", b"original")
        self.assertEqual(self.storage.hash_object("uploads/x", etag), (sha(b"original"), 8))
        self.put_object("uploads/x", b"replaced")
        with self.assertRaises(ObjectChanged):
            self.storage.hash_object("uploads/x", etag)

    def test_copying_is_pinned_to_the_etag_that_was_checked(self):
        from ingestion.uploads.storage import ObjectChanged

        etag = self.put_object("uploads/y", b"original")
        self.put_object("uploads/y", b"replaced")
        with self.assertRaises(ObjectChanged):
            self.storage.copy_if_match("uploads/y", "artifacts/y", etag)
        self.assertFalse(self.storage.exists("artifacts/y"))
        with self.assertRaises(ObjectChanged):
            self.storage.copy_if_match("uploads/gone", "artifacts/z", etag)

    def test_a_failed_download_leaves_no_partial_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "tenant_id=a" / "orders.csv"
            with self.assertRaises(Exception):
                self.storage.download("uploads/missing", target)
            self.assertFalse(target.exists())
            self.assertEqual(list(target.parent.iterdir()), [])

    def test_presigned_urls_use_the_public_endpoint_not_the_internal_one(self):
        from ingestion.uploads.storage import UploadStorage, UploadStorageSettings

        storage = UploadStorage(UploadStorageSettings(
            bucket=self.bucket, endpoint_url="http://minio:9000", public_endpoint_url="https://files.example.test",
            access_key="k", secret_key="s"))
        post = storage.presign_post("uploads/t/1", "text/csv", 10, 900)
        self.assertTrue(post["url"].startswith("https://files.example.test/"), post["url"])


class TestSessionsInTheDatabase(UploadApiCase):
    def test_a_completed_session_must_point_at_an_artifact(self):
        import psycopg

        self.create()
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.sql("UPDATE upload_sessions SET status = 'completed'")

    def test_unknown_statuses_and_bad_hashes_are_refused_by_the_database(self):
        import psycopg

        self.create()
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.sql("UPDATE upload_sessions SET status = 'weird'")
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.sql("UPDATE upload_sessions SET declared_sha256 = 'XYZ'")

    def test_stale_pending_sessions_are_expired_and_their_objects_removed(self):
        ticket = self.create().json()
        self.put(ticket)
        self.assertEqual(len(self.keys("uploads/")), 1)
        self.assertEqual(self.us.expire_stale_sessions(self.storage, self.policy), 0)     # still inside its window
        self.sql("UPDATE upload_sessions SET expires_at = NOW() - interval '1 hour'")
        self.assertEqual(self.us.expire_stale_sessions(self.storage, self.policy), 1)
        self.assertEqual(self.keys("uploads/"), [])
        self.assertEqual(self.sql("SELECT status FROM upload_sessions"), [("expired",)])


class TestStagingAndIngestion(UploadApiCase):
    def test_staging_writes_the_newest_upload_where_ingestion_expects_it(self):
        old = CSV
        new = CSV + b"O99,9.50\n"
        _, first = self.upload_all(data=old, filename="Q3 orders.csv")
        _, second = self.upload_all(data=new, filename="orders v2.csv")
        _, returns = self.upload_all(dataset="returns", data=CSV.replace(b"order_id", b"return_id"), filename="r.csv")

        with tempfile.TemporaryDirectory() as landing:
            staged = self.us.stage_completed_uploads(self.storage, Path(landing))
            self.assertEqual({(s["tenant"], s["dataset"]) for s in staged}, {("acme", "orders"), ("acme", "returns")})
            self.assertEqual((Path(landing) / "tenant_id=acme" / "orders.csv").read_bytes(), new)
            self.assertEqual(sorted(p.name for p in (Path(landing) / "tenant_id=acme").iterdir()), ["orders.csv", "returns.csv"])

        status = dict(self.sql("SELECT artifact_id::text, status FROM upload_sessions"))
        self.assertEqual(status[first.json()["artifact_id"]], "superseded")
        self.assertEqual(status[second.json()["artifact_id"]], "staged")
        self.assertEqual(status[returns.json()["artifact_id"]], "staged")
        with tempfile.TemporaryDirectory() as landing:
            self.assertEqual(self.us.stage_completed_uploads(self.storage, Path(landing)), [])   # nothing left to stage

    def test_an_unsafe_tenant_folder_name_is_never_written(self):
        self.sql("UPDATE tenants SET external_id = '../escape' WHERE id = %s", (self.tenant,))
        self.upload_all()
        with tempfile.TemporaryDirectory() as landing:
            self.assertEqual(self.us.stage_completed_uploads(self.storage, Path(landing)), [])
            self.assertEqual(list(Path(landing).rglob("*")), [])
        self.assertEqual(self.sql("SELECT status FROM upload_sessions"), [("completed",)])

    def test_uploaded_files_flow_through_the_existing_ingestion_and_keep_their_identity(self):
        import ingest_bronze as ib
        from test_embedded_postgres import FileS3

        ticket, done = self.upload_all(filename="Q3 orders FINAL.csv")
        artifact_id = done.json()["artifact_id"]
        with tempfile.TemporaryDirectory() as landing:
            self.us.stage_completed_uploads(self.storage, Path(landing))
            s3 = FileS3()
            with mock.patch.object(ib, "get_s3_client", lambda: s3), \
                    mock.patch.object(ib, "ensure_bucket_exists", lambda *a, **k: None), \
                    mock.patch.object(ib, "TEMP_DIR", Path(tempfile.mkdtemp())):
                ib.main(run_id="api_run_1", data_dir=Path(landing))

        manifest = self.sql("SELECT tenant_id, dataset, source_file, status, artifact_id::text FROM ingestion_manifest")
        self.assertEqual(manifest, [("acme", "orders", "orders.csv", "SUCCESS", artifact_id)])
        # the artifact the API registered is the one ingestion used; its label is still the caller's file name
        self.assertEqual(self.sql("SELECT count(*), min(display_filename) FROM upload_artifacts"), [(1, "Q3 orders FINAL.csv")])
        snapshots = self.sql("SELECT s.ingestion_run_id, a.artifact_id::text FROM dataset_snapshots s "
                             "JOIN snapshot_artifacts a ON a.snapshot_id = s.id")
        self.assertEqual(snapshots, [("api_run_1", artifact_id)])


class TestHealth(UploadApiCase):
    def test_the_bucket_is_created_only_when_asked(self):
        from api.app import create_app
        from ingestion.uploads.storage import UploadStorage, UploadStorageSettings

        def fresh():
            return UploadStorage(UploadStorageSettings(
                bucket=f"made-{next(_TEST_NUMBER)}", endpoint_url=self.endpoint, public_endpoint_url=self.endpoint,
                access_key="test", secret_key="test"))

        quiet = fresh()
        create_app(self.auth, quiet, self.policy)
        with self.assertRaises(Exception):
            quiet.client.head_bucket(Bucket=quiet.settings.bucket)
        eager = fresh()
        with mock.patch.dict(os.environ, {"ATLAS_ENSURE_UPLOAD_BUCKET": "1"}):
            create_app(self.auth, eager, self.policy)
        eager.client.head_bucket(Bucket=eager.settings.bucket)

    def test_health_endpoints_need_no_token(self):
        self.assertEqual(self.client.get("/healthz").json(), {"status": "ok"})
        self.assertEqual(self.client.get("/readyz").json(), {"status": "ready"})


if __name__ == "__main__":
    unittest.main()
