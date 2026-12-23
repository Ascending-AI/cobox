"""Minisign Ed25519 signature verification, SemVer comparison, and signed manifest parsing."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import total_ordering
from typing import Any
from urllib.parse import urlsplit

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

# Pinned minisign Ed25519 public keys (active + standby) for verifying `release.json`.
# Real production keys are pinned right before cutting the first public release tag.
# Until populated, stable-channel verification fails closed unless the host operator
# explicitly supplies `[update].public_keys` in config.toml.
RELEASE_PUBLIC_KEYS: tuple[str, ...] = ()

_COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SEMVER_RE = re.compile(
    r"^(?P<major>0|[1-9][0-9]*)\.(?P<minor>0|[1-9][0-9]*)\.(?P<patch>0|[1-9][0-9]*)"
    r"(?:-(?P<prerelease>(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
    r"(?:\.(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?"
    r"(?:\+(?P<build>[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$"
)
_PEP440_DEV_RE = re.compile(
    r"^(?P<major>0|[1-9][0-9]*)\.(?P<minor>0|[1-9][0-9]*)\.(?P<patch>0|[1-9][0-9]*)"
    r"\.dev(?P<dev>0|[1-9][0-9]*)(?:\+[0-9A-Za-z._-]+)?$"
)
_UNTRUSTED_PREFIX = "untrusted comment:"
_TRUSTED_PREFIX = "trusted comment: "
_ALG_LEGACY_ED = b"Ed"
_ALG_PREHASH_ED = b"ED"
_DEFAULT_ALLOWED_HOSTS = frozenset({"github.com"})


class ReleaseVerificationError(ValueError):
    """Fail-closed error raised when a release manifest or signature cannot be verified."""


@total_ordering
@dataclass(frozen=True, slots=True)
class SemVer:
    """Strict SemVer 2.0.0 version with precedence comparison (build metadata ignored)."""

    major: int
    minor: int
    patch: int
    prerelease: tuple[int | str, ...] = ()
    build: str | None = None

    def _precedence_key(self) -> tuple[int, int, int, int, tuple[tuple[int, int | str], ...]]:
        # No prerelease has higher precedence than any prerelease (SemVer 2.0.0 §11.3).
        # Within prerelease identifiers, numeric < alphanumeric (SemVer 2.0.0 §11.4.3).
        if not self.prerelease:
            return (self.major, self.minor, self.patch, 1, ())
        encoded = tuple(
            (0, item) if isinstance(item, int) else (1, item) for item in self.prerelease
        )
        return (self.major, self.minor, self.patch, 0, encoded)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SemVer):
            return NotImplemented
        return self._precedence_key() == other._precedence_key()

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, SemVer):
            return NotImplemented
        return self._precedence_key() < other._precedence_key()


def parse_semver(value: Any, *, allow_pep440_dev: bool = False) -> SemVer:
    """Parse a strict SemVer 2.0.0 string (rejecting path separators, whitespace, control chars)."""
    if not isinstance(value, str) or not value:
        raise ReleaseVerificationError(f"invalid SemVer version {value!r}")
    match = _SEMVER_RE.fullmatch(value)
    if match is None:
        if allow_pep440_dev:
            dev_match = _PEP440_DEV_RE.fullmatch(value)
            if dev_match is not None:
                return SemVer(
                    major=int(dev_match.group("major")),
                    minor=int(dev_match.group("minor")),
                    patch=int(dev_match.group("patch")),
                    prerelease=("dev", int(dev_match.group("dev"))),
                )
        raise ReleaseVerificationError(
            f"invalid SemVer version {value!r} (expected MAJOR.MINOR.PATCH[-prerelease][+build])"
        )
    raw_pre = match.group("prerelease")
    prerelease: tuple[int | str, ...] = ()
    if raw_pre:
        prerelease = tuple(int(part) if part.isdigit() else part for part in raw_pre.split("."))
    return SemVer(
        major=int(match.group("major")),
        minor=int(match.group("minor")),
        patch=int(match.group("patch")),
        prerelease=prerelease,
        build=match.group("build"),
    )


@dataclass(frozen=True, slots=True)
class ParsedPublicKey:
    key_id: bytes
    public_bytes: bytes

    @property
    def key_id_hex(self) -> str:
        return self.key_id.hex()


@dataclass(frozen=True, slots=True)
class ReleaseManifest:
    schema: int
    version: str
    commit: str
    published_at: datetime
    urgent: bool
    ledger_schema: int
    minimum_reader_version: int
    requirements_url: str
    requirements_sha256: str
    wheel_url: str | None = None
    wheel_sha256: str | None = None


def encode_minisign_public_key(public_bytes: bytes, key_id: bytes) -> str:
    """Encode a 32-byte Ed25519 public key and 8-byte key ID into minisign base64."""
    if len(public_bytes) != 32:
        raise ValueError("Ed25519 public key must be 32 bytes")
    if len(key_id) != 8:
        raise ValueError("minisign key ID must be 8 bytes")
    return base64.b64encode(_ALG_LEGACY_ED + key_id + public_bytes).decode("ascii")


def parse_minisign_public_key(text: str) -> ParsedPublicKey:
    """Parse a minisign Ed25519 public key (raw base64 line or 2-line `.pub` text)."""
    if not isinstance(text, str) or not text.strip():
        raise ReleaseVerificationError(
            "malformed minisign public key: empty value; "
            "next: verify [update].public_keys in config.toml"
        )
    lines = [line.strip() for line in text.strip().splitlines() if line.strip()]
    if len(lines) == 2 and lines[0].startswith(_UNTRUSTED_PREFIX):
        encoded = lines[1]
    elif len(lines) == 1:
        encoded = lines[0]
    else:
        raise ReleaseVerificationError(
            "malformed minisign public key: expected 1 base64 line or 2-line .pub format; "
            "next: verify [update].public_keys in config.toml"
        )
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError) as error:
        raise ReleaseVerificationError(
            f"malformed minisign public key: invalid base64 ({error}); "
            "next: verify [update].public_keys in config.toml"
        ) from error
    if len(raw) != 42:
        raise ReleaseVerificationError(
            f"malformed minisign public key: expected 42 bytes, got {len(raw)}; "
            "next: verify [update].public_keys in config.toml"
        )
    alg = raw[0:2]
    if alg != _ALG_LEGACY_ED:
        raise ReleaseVerificationError(
            f"unsupported minisign public key algorithm {alg!r} (expected b'Ed'); "
            "next: verify [update].public_keys in config.toml"
        )
    key_id = raw[2:10]
    pub_bytes = raw[10:42]
    try:
        Ed25519PublicKey.from_public_bytes(pub_bytes)
    except ValueError as error:
        raise ReleaseVerificationError(
            f"malformed minisign Ed25519 public key: {error}; "
            "next: verify [update].public_keys in config.toml"
        ) from error
    return ParsedPublicKey(key_id=key_id, public_bytes=pub_bytes)


def sign_minisign(
    payload: bytes,
    private_key: Ed25519PrivateKey,
    key_id: bytes,
    *,
    trusted_comment: str,
    untrusted_comment: str = "signature from cobox release key",
    prehashed: bool = True,
) -> str:
    """Produce a standard 4-line minisign Ed25519 signature (`ED` prehashed by default)."""
    if len(key_id) != 8:
        raise ValueError("minisign key ID must be 8 bytes")
    if "\n" in trusted_comment or "\r" in trusted_comment:
        raise ValueError("trusted_comment must be a single line")
    if "\n" in untrusted_comment or "\r" in untrusted_comment:
        raise ValueError("untrusted_comment must be a single line")
    if prehashed:
        alg = _ALG_PREHASH_ED
        data_to_sign = hashlib.blake2b(payload, digest_size=64).digest()
    else:
        alg = _ALG_LEGACY_ED
        data_to_sign = payload
    signature = private_key.sign(data_to_sign)
    global_signature = private_key.sign(signature + trusted_comment.encode("utf-8"))
    sig_b64 = base64.b64encode(alg + key_id + signature).decode("ascii")
    global_b64 = base64.b64encode(global_signature).decode("ascii")
    return (
        f"untrusted comment: {untrusted_comment}\n"
        f"{sig_b64}\n"
        f"trusted comment: {trusted_comment}\n"
        f"{global_b64}\n"
    )


def verify_minisign(payload: bytes, sig_text: str, public_keys: Sequence[str]) -> str:
    """Verify a prehashed (`ED`) minisign Ed25519 signature and return the verified trusted comment.

    Accepts ONLY prehashed BLAKE2b-512 (`ED`) signatures to eliminate algorithm-byte ambiguity,
    verifying key ID match, data signature, and global trusted-comment signature.
    Fails closed with `ReleaseVerificationError` on any violation.
    """
    if not public_keys:
        raise ReleaseVerificationError(
            "no release signing public keys are pinned yet; refusing unverified stable release; "
            'next: configure [update].public_keys in config.toml or use [update].channel = "main"'
        )
    parsed_keys = [parse_minisign_public_key(key) for key in public_keys]
    if not isinstance(sig_text, str) or not sig_text.strip():
        raise ReleaseVerificationError(
            "malformed minisign signature: empty signature file; "
            "next: verify release assets or retry `cobox update`"
        )
    raw_lines = sig_text.splitlines()
    while raw_lines and raw_lines[-1] == "":
        raw_lines.pop()
    if len(raw_lines) != 4:
        raise ReleaseVerificationError(
            f"malformed minisign signature: expected 4 lines, got {len(raw_lines)}; "
            "next: verify release assets or retry `cobox update`"
        )
    untrusted_line, sig_b64, trusted_line, global_b64 = raw_lines
    if not untrusted_line.startswith(_UNTRUSTED_PREFIX):
        raise ReleaseVerificationError(
            "malformed minisign signature: missing untrusted comment header; "
            "next: verify release assets or retry `cobox update`"
        )
    if not trusted_line.startswith(_TRUSTED_PREFIX):
        raise ReleaseVerificationError(
            "malformed minisign signature: missing trusted comment header; "
            "next: verify release assets or retry `cobox update`"
        )
    trusted_comment = trusted_line[len(_TRUSTED_PREFIX) :]
    try:
        sig_blob = base64.b64decode(sig_b64.strip(), validate=True)
    except (binascii.Error, ValueError) as error:
        raise ReleaseVerificationError(
            f"malformed minisign signature: invalid signature base64 ({error}); "
            "next: verify release assets or retry `cobox update`"
        ) from error
    if len(sig_blob) != 74:
        raise ReleaseVerificationError(
            f"malformed minisign signature: expected 74-byte signature block, got {len(sig_blob)}; "
            "next: verify release assets or retry `cobox update`"
        )
    try:
        global_sig = base64.b64decode(global_b64.strip(), validate=True)
    except (binascii.Error, ValueError) as error:
        raise ReleaseVerificationError(
            f"malformed minisign signature: invalid global signature base64 ({error}); "
            "next: verify release assets or retry `cobox update`"
        ) from error
    if len(global_sig) != 64:
        raise ReleaseVerificationError(
            f"malformed minisign signature: expected 64-byte global signature, "
            f"got {len(global_sig)}; next: verify release assets or retry `cobox update`"
        )

    alg = sig_blob[0:2]
    key_id = sig_blob[2:10]
    signature = sig_blob[10:74]
    if alg != _ALG_PREHASH_ED:
        raise ReleaseVerificationError(
            f"unsupported minisign signature algorithm {alg!r} "
            "(only prehashed b'ED' signatures are accepted); "
            "next: verify release assets or upgrade cobox from a trusted channel"
        )
    data_to_verify = hashlib.blake2b(payload, digest_size=64).digest()

    matching = [key for key in parsed_keys if key.key_id == key_id]
    if not matching:
        raise ReleaseVerificationError(
            f"release signature key ID {key_id.hex()} does not match any pinned public key; "
            "next: verify [update].public_keys or reinstall cobox from a trusted release"
        )

    global_payload = signature + trusted_comment.encode("utf-8")
    last_reason = "payload signature is invalid"
    for candidate_key in matching:
        verifier = Ed25519PublicKey.from_public_bytes(candidate_key.public_bytes)
        try:
            verifier.verify(signature, data_to_verify)
        except InvalidSignature:
            last_reason = "payload signature is invalid"
            continue
        try:
            verifier.verify(global_sig, global_payload)
        except InvalidSignature:
            last_reason = "trusted comment signature is invalid"
            continue
        return trusted_comment

    raise ReleaseVerificationError(
        f"release signature verification failed ({last_reason}); "
        "next: do not install this release and check upstream release status"
    )


def verify_trusted_comment(trusted_comment: str, manifest: ReleaseManifest) -> None:
    """Verify signed trusted comment bindings against `manifest.version` and `manifest.commit`.

    When the trusted comment uses our `version=... commit=...` format (or specifies either field),
    both `version` and `commit` must be present, unique, and match the manifest exactly.
    """
    tokens = trusted_comment.split()
    kv: dict[str, str] = {}
    for token in tokens:
        if "=" in token:
            key, value = token.split("=", 1)
            if key in {"version", "commit"}:
                if key in kv:
                    raise ReleaseVerificationError(
                        f"release signature trusted comment repeats {key!r}; "
                        "next: do not install this release and check upstream release status"
                    )
                kv[key] = value
        elif token.startswith("file:") and token != "file:release.json":
            raise ReleaseVerificationError(
                f"release signature trusted comment names unexpected file {token!r}; "
                "next: do not install this release and check upstream release status"
            )
    if ("version" in kv or "commit" in kv) and (
        kv.get("version") != manifest.version or kv.get("commit") != manifest.commit
    ):
        raise ReleaseVerificationError(
            "release signature trusted comment does not match manifest "
            f"(comment version={kv.get('version')!r} commit={kv.get('commit')!r}, "
            f"manifest version={manifest.version!r} commit={manifest.commit!r}); "
            "next: do not install this release and check upstream release status"
        )


def _validate_asset_url(url: Any, field_name: str, *, allowed_base_url: str | None) -> str:
    if not isinstance(url, str) or not url:
        raise ReleaseVerificationError(f"release manifest {field_name} must be a non-empty URL")
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in url):
        raise ReleaseVerificationError(
            f"release manifest {field_name} must not contain whitespace or control characters"
        )
    try:
        parsed = urlsplit(url)
    except ValueError as error:
        raise ReleaseVerificationError(
            f"release manifest {field_name} is not a valid URL: {error}"
        ) from error
    if not parsed.scheme or not parsed.netloc:
        raise ReleaseVerificationError(
            f"release manifest {field_name} must be an absolute URL (got {url!r})"
        )
    if parsed.username or parsed.password:
        raise ReleaseVerificationError(f"release manifest {field_name} must not embed credentials")
    if allowed_base_url is not None:
        base = urlsplit(allowed_base_url)
        if (parsed.scheme, parsed.netloc) == (base.scheme, base.netloc):
            return url
    if parsed.scheme == "https" and (parsed.hostname or "").lower() in _DEFAULT_ALLOWED_HOSTS:
        return url
    expected = (
        f"HTTPS on github.com or {allowed_base_url}"
        if allowed_base_url is not None
        else "HTTPS on github.com"
    )
    raise ReleaseVerificationError(
        f"release manifest {field_name} ({url!r}) is outside allowed origin ({expected})"
    )


def _validate_sha256(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise ReleaseVerificationError(
            f"release manifest {field_name} must be a 64-character lowercase hex SHA-256 digest"
        )
    return value


def parse_release_manifest(data: bytes, *, allowed_base_url: str | None = None) -> ReleaseManifest:
    """Parse and validate a verified `release.json` payload."""
    try:
        raw = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        raise ReleaseVerificationError(f"release manifest is not valid JSON: {error}") from error
    if not isinstance(raw, dict):
        raise ReleaseVerificationError("release manifest must be a JSON object")

    schema = raw.get("schema")
    if type(schema) is not int or schema != 1:
        raise ReleaseVerificationError(
            f"unsupported release manifest schema {schema!r} (expected 1); "
            "next: upgrade cobox from a trusted release"
        )

    version = raw.get("version")
    parse_semver(version)

    commit = raw.get("commit")
    if not isinstance(commit, str) or not _COMMIT_RE.fullmatch(commit):
        raise ReleaseVerificationError(
            "release manifest commit must be a 40-character lowercase hex SHA"
        )

    published_raw = raw.get("published_at")
    if not isinstance(published_raw, str) or not published_raw.strip():
        raise ReleaseVerificationError(
            "release manifest published_at must be a timezone-aware ISO-8601 UTC timestamp"
        )
    try:
        parsed_published = datetime.fromisoformat(published_raw.replace("Z", "+00:00"))
    except ValueError as error:
        raise ReleaseVerificationError(
            f"release manifest published_at is invalid ({published_raw!r}): {error}"
        ) from error
    if parsed_published.tzinfo is None:
        raise ReleaseVerificationError(
            f"release manifest published_at must include a timezone ({published_raw!r})"
        )
    published_at = parsed_published.astimezone(UTC)

    urgent = raw.get("urgent")
    if type(urgent) is not bool:
        raise ReleaseVerificationError("release manifest urgent must be a boolean")

    ledger_schema = raw.get("ledger_schema")
    if type(ledger_schema) is not int or ledger_schema < 1:
        raise ReleaseVerificationError("release manifest ledger_schema must be a positive integer")

    minimum_reader_version = raw.get("minimum_reader_version")
    if type(minimum_reader_version) is not int or not (
        1 <= minimum_reader_version <= ledger_schema
    ):
        raise ReleaseVerificationError(
            "release manifest minimum_reader_version must be an integer between 1 and ledger_schema"
        )

    requirements_url = _validate_asset_url(
        raw.get("requirements_url"), "requirements_url", allowed_base_url=allowed_base_url
    )
    requirements_sha256 = _validate_sha256(raw.get("requirements_sha256"), "requirements_sha256")

    wheel_url_raw = raw.get("wheel_url")
    wheel_sha256_raw = raw.get("wheel_sha256")
    if (wheel_url_raw is None) != (wheel_sha256_raw is None):
        raise ReleaseVerificationError(
            "release manifest wheel_url and wheel_sha256 must either both be set or both omitted"
        )
    wheel_url = (
        _validate_asset_url(wheel_url_raw, "wheel_url", allowed_base_url=allowed_base_url)
        if wheel_url_raw is not None
        else None
    )
    wheel_sha256 = (
        _validate_sha256(wheel_sha256_raw, "wheel_sha256") if wheel_sha256_raw is not None else None
    )

    return ReleaseManifest(
        schema=schema,
        version=version,
        commit=commit,
        published_at=published_at,
        urgent=urgent,
        ledger_schema=ledger_schema,
        minimum_reader_version=minimum_reader_version,
        requirements_url=requirements_url,
        requirements_sha256=requirements_sha256,
        wheel_url=wheel_url,
        wheel_sha256=wheel_sha256,
    )
