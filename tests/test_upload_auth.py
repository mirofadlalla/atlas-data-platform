"""Token verification for the upload API: what is accepted, and the attacks that must not be."""

import base64
import json
from pathlib import Path
import sys
import time
import unittest
import uuid

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from api.auth import AuthError, Authenticator, AuthSettings, ConfigError  # noqa: E402

ISSUER, AUDIENCE = "https://idp.example.test/", "atlas-api"
SECRET = "s" * 40
TENANT = str(uuid.uuid4())

_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
PRIVATE_PEM = _KEY.private_bytes(
    serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
PUBLIC_PEM = _KEY.public_key().public_bytes(
    serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo).decode()


def claims(**override):
    base = {"iss": ISSUER, "aud": AUDIENCE, "sub": "user-1", "tenant_id": TENANT,
            "scope": "openid atlas:upload", "exp": int(time.time()) + 600}
    base.update(override)
    return {k: v for k, v in base.items() if v is not None}


def rs_settings(**kw):
    return AuthSettings(issuer=ISSUER, audience=AUDIENCE, algorithms=("RS256",), public_key=PUBLIC_PEM, **kw)


def hs_settings(**kw):
    return AuthSettings(issuer=ISSUER, audience=AUDIENCE, algorithms=("HS256",), secret=SECRET, **kw)


class TestAcceptedTokens(unittest.TestCase):
    def test_valid_rs256_token_yields_the_tenant_from_the_claim(self):
        token = jwt.encode(claims(), PRIVATE_PEM, algorithm="RS256")
        who = Authenticator(rs_settings()).verify(token)
        self.assertEqual((who.subject, who.tenant_uuid), ("user-1", TENANT))
        self.assertIn("atlas:upload", who.scopes)

    def test_valid_hs256_token_for_development(self):
        who = Authenticator(hs_settings()).verify(jwt.encode(claims(), SECRET, algorithm="HS256"))
        self.assertEqual(who.tenant_uuid, TENANT)

    def test_scope_may_be_a_list_claim_and_the_tenant_claim_name_is_configurable(self):
        token = jwt.encode(claims(scope=None, scp=["atlas:upload"], org=TENANT, tenant_id=None), SECRET, algorithm="HS256")
        who = Authenticator(hs_settings(tenant_claim="org")).verify(token)
        self.assertEqual(who.tenant_uuid, TENANT)

    def test_keys_can_come_from_a_jwks_client(self):
        class FakeJwks:
            def get_signing_key_from_jwt(self, token):
                return type("K", (), {"key": PUBLIC_PEM})()

        settings = AuthSettings(issuer=ISSUER, audience=AUDIENCE, algorithms=("RS256",), jwks_url="https://idp.example.test/jwks")
        who = Authenticator(settings, jwk_client=FakeJwks()).verify(jwt.encode(claims(), PRIVATE_PEM, algorithm="RS256"))
        self.assertEqual(who.tenant_uuid, TENANT)


class TestRejectedTokens(unittest.TestCase):
    def reject(self, token, settings=None, status=401):
        with self.assertRaises(AuthError) as ctx:
            Authenticator(settings or rs_settings()).verify(token)
        self.assertEqual(ctx.exception.status, status)
        return ctx.exception

    def rs(self, **override):
        return jwt.encode(claims(**override), PRIVATE_PEM, algorithm="RS256")

    def test_expired_wrong_issuer_wrong_audience_and_missing_claims(self):
        self.reject(self.rs(exp=int(time.time()) - 3600))
        self.reject(self.rs(iss="https://evil.test/"))
        self.reject(self.rs(aud="another-api"))
        self.reject(self.rs(sub=None))
        self.reject(self.rs(exp=None))

    def test_tampered_or_foreign_signature(self):
        token = self.rs()
        header, payload, signature = token.split(".")
        forged = base64.urlsafe_b64encode(json.dumps({**claims(), "tenant_id": str(uuid.uuid4())}).encode()).rstrip(b"=").decode()
        self.reject(f"{header}.{forged}.{signature}")
        other = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
        self.reject(jwt.encode(claims(), other, algorithm="RS256"))
        self.reject("not-a-jwt")

    def test_alg_none_is_rejected(self):
        header = base64.urlsafe_b64encode(b'{"alg":"none","typ":"JWT"}').rstrip(b"=").decode()
        payload = base64.urlsafe_b64encode(json.dumps(claims()).encode()).rstrip(b"=").decode()
        self.reject(f"{header}.{payload}.")

    def test_algorithm_confusion_public_key_used_as_an_hmac_secret(self):
        # The attacker knows the public key, so signs an HS256 token with it. A verifier that lets the
        # token pick its algorithm would accept this. Ours only accepts what the configuration says.
        import hashlib
        import hmac

        def b64(raw: bytes) -> str:
            return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

        header = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
        payload = b64(json.dumps(claims()).encode())
        signature = b64(hmac.new(PUBLIC_PEM.encode(), f"{header}.{payload}".encode(), hashlib.sha256).digest())
        error = self.reject(f"{header}.{payload}.{signature}")
        self.assertIn("InvalidAlgorithmError", error.message)   # refused because of the algorithm, not a typo

    def test_tenant_claim_must_be_a_uuid(self):
        for bad in ("acme", "", "123", None):
            with self.subTest(tenant=bad):
                self.reject(self.rs(tenant_id=bad))

    def test_missing_scope_is_forbidden_not_unauthorised(self):
        error = self.reject(self.rs(scope="openid profile"), status=403)
        self.assertEqual(error.code, "insufficient_scope")
        self.reject(self.rs(scope=None), status=403)


class TestSettingsValidation(unittest.TestCase):
    def test_misconfiguration_stops_the_service(self):
        cases = {
            "no issuer": dict(issuer="", audience=AUDIENCE, algorithms=("RS256",), public_key=PUBLIC_PEM),
            "no audience": dict(issuer=ISSUER, audience="", algorithms=("RS256",), public_key=PUBLIC_PEM),
            "no key": dict(issuer=ISSUER, audience=AUDIENCE, algorithms=("RS256",)),
            "two keys": dict(issuer=ISSUER, audience=AUDIENCE, algorithms=("RS256",), public_key=PUBLIC_PEM, secret=SECRET),
            "alg none": dict(issuer=ISSUER, audience=AUDIENCE, algorithms=("none",), secret=SECRET),
            "short secret": dict(issuer=ISSUER, audience=AUDIENCE, algorithms=("HS256",), secret="short"),
            "hmac with a public key": dict(issuer=ISSUER, audience=AUDIENCE, algorithms=("HS256",), public_key=PUBLIC_PEM),
            "rsa with a secret": dict(issuer=ISSUER, audience=AUDIENCE, algorithms=("RS256",), secret=SECRET),
        }
        for name, kwargs in cases.items():
            with self.subTest(name), self.assertRaises(ConfigError):
                AuthSettings(**kwargs)

    def test_from_env_defaults_follow_the_key_type(self):
        import os
        from unittest import mock

        env = {"ATLAS_JWT_ISSUER": ISSUER, "ATLAS_JWT_AUDIENCE": AUDIENCE, "ATLAS_JWT_SECRET": SECRET}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(AuthSettings.from_env().algorithms, ("HS256",))
        env = {"ATLAS_JWT_ISSUER": ISSUER, "ATLAS_JWT_AUDIENCE": AUDIENCE, "ATLAS_JWT_PUBLIC_KEY": PUBLIC_PEM}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(AuthSettings.from_env().algorithms, ("RS256",))
        with mock.patch.dict(os.environ, {}, clear=True), self.assertRaises(ConfigError):
            AuthSettings.from_env()


if __name__ == "__main__":
    unittest.main()
