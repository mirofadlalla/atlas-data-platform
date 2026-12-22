"""Bearer-token authentication. The tenant comes from a verified claim, never from the request.

The token is verified for signature, expiry, issuer and audience. The accepted algorithms are fixed
by configuration, not read from the token header: a shared-secret algorithm (HS256) is only allowed
together with a secret, and asymmetric algorithms only with a public key or a JWKS URL. That rules out
the "algorithm confusion" attack where a public key is replayed as an HMAC secret.
"""

from __future__ import annotations

from dataclasses import dataclass
import os
from typing import Any, FrozenSet, Optional, Tuple
import uuid

import jwt

ASYMMETRIC = {"RS256", "RS384", "RS512", "ES256", "ES384", "ES512", "PS256", "PS384", "PS512"}
SYMMETRIC = {"HS256", "HS384", "HS512"}
MIN_SECRET_BYTES = 32


class ConfigError(RuntimeError):
    """The service is misconfigured; it must not start (and so cannot run unauthenticated)."""


class AuthError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


@dataclass(frozen=True)
class Principal:
    subject: str
    tenant_uuid: str
    scopes: FrozenSet[str]


@dataclass(frozen=True)
class AuthSettings:
    issuer: str
    audience: str
    algorithms: Tuple[str, ...]
    jwks_url: Optional[str] = None
    public_key: Optional[str] = None
    secret: Optional[str] = None
    tenant_claim: str = "tenant_id"
    upload_scope: str = "atlas:upload"
    leeway_seconds: int = 30

    def __post_init__(self):
        if not self.issuer or not self.audience:
            raise ConfigError("ATLAS_JWT_ISSUER and ATLAS_JWT_AUDIENCE are required")
        sources = [s for s in (self.jwks_url, self.public_key, self.secret) if s]
        if len(sources) != 1:
            raise ConfigError("set exactly one of ATLAS_JWT_JWKS_URL, ATLAS_JWT_PUBLIC_KEY, ATLAS_JWT_SECRET")
        unknown = set(self.algorithms) - ASYMMETRIC - SYMMETRIC
        if not self.algorithms or unknown:
            raise ConfigError(f"unsupported JWT algorithms: {sorted(unknown) or 'none given'} ('none' is never accepted)")
        if self.secret:
            if set(self.algorithms) - SYMMETRIC:
                raise ConfigError("a shared secret can only be used with HS256/HS384/HS512")
            if len(self.secret.encode()) < MIN_SECRET_BYTES:
                raise ConfigError(f"ATLAS_JWT_SECRET must be at least {MIN_SECRET_BYTES} bytes")
        elif set(self.algorithms) - ASYMMETRIC:
            raise ConfigError("a public key or JWKS URL can only be used with asymmetric algorithms (RS*/ES*/PS*)")

    @classmethod
    def from_env(cls) -> "AuthSettings":
        secret = os.getenv("ATLAS_JWT_SECRET") or None
        default_algorithms = "HS256" if secret else "RS256"
        return cls(
            issuer=os.getenv("ATLAS_JWT_ISSUER", ""),
            audience=os.getenv("ATLAS_JWT_AUDIENCE", ""),
            algorithms=tuple(a.strip() for a in os.getenv("ATLAS_JWT_ALGORITHMS", default_algorithms).split(",") if a.strip()),
            jwks_url=os.getenv("ATLAS_JWT_JWKS_URL") or None,
            public_key=os.getenv("ATLAS_JWT_PUBLIC_KEY") or None,
            secret=secret,
            tenant_claim=os.getenv("ATLAS_JWT_TENANT_CLAIM", "tenant_id"),
            upload_scope=os.getenv("ATLAS_JWT_UPLOAD_SCOPE", "atlas:upload"),
        )


def _scopes(claims: dict) -> FrozenSet[str]:
    raw: Any = claims.get("scope", claims.get("scp", ""))
    if isinstance(raw, str):
        raw = raw.split()
    return frozenset(str(s) for s in raw) if isinstance(raw, (list, tuple, set)) else frozenset()


class Authenticator:
    def __init__(self, settings: AuthSettings, jwk_client: Any = None):
        self.settings = settings
        self._jwk_client = jwk_client
        if settings.jwks_url and jwk_client is None:
            self._jwk_client = jwt.PyJWKClient(settings.jwks_url, cache_keys=True, lifespan=3600)

    def _key(self, token: str) -> Any:
        if self._jwk_client is not None:
            return self._jwk_client.get_signing_key_from_jwt(token).key
        return self.settings.public_key or self.settings.secret

    def verify(self, token: str) -> Principal:
        s = self.settings
        try:
            claims = jwt.decode(
                token,
                self._key(token),
                algorithms=list(s.algorithms),
                issuer=s.issuer,
                audience=s.audience,
                leeway=s.leeway_seconds,
                options={"require": ["exp", "iss", "aud", "sub"]},
            )
        except jwt.PyJWTError as exc:
            raise AuthError(401, "invalid_token", f"invalid or expired token ({type(exc).__name__})")
        try:
            tenant_uuid = str(uuid.UUID(str(claims.get(s.tenant_claim, ""))))
        except ValueError:
            raise AuthError(401, "invalid_token", f"token has no valid '{s.tenant_claim}' claim")
        scopes = _scopes(claims)
        if s.upload_scope not in scopes:
            raise AuthError(403, "insufficient_scope", f"token lacks the '{s.upload_scope}' scope")
        return Principal(subject=str(claims["sub"]), tenant_uuid=tenant_uuid, scopes=scopes)
