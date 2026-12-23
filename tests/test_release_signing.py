"""Unit tests for minisign Ed25519 verification, SemVer checks, release.json, and CI scripts."""

from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import stat
from datetime import UTC, datetime
from pathlib import Path

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)

from cobox.core import release_signing
from cobox.core.db import MIGRATIONS
from cobox.core.release_signing import (
    ReleaseVerificationError,
    encode_minisign_public_key,
    parse_minisign_public_key,
    parse_release_manifest,
    parse_semver,
    sign_minisign,
    verify_minisign,
    verify_trusted_comment,
)

ROOT = Path(__file__).resolve().parents[1]
COMMIT_A = "a" * 40
COMMIT_B = "b" * 40
SHA256_A = "1" * 64
SHA256_B = "2" * 64


def _load_script(name: str):
    path = ROOT / "scripts" / name
    spec = importlib.util.spec_from_file_location(name.removesuffix(".py"), path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _make_key(key_id: bytes) -> tuple[Ed25519PrivateKey, str]:
    private_key = Ed25519PrivateKey.generate()
    pub_bytes = private_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    return private_key, encode_minisign_public_key(pub_bytes, key_id)


def _valid_manifest_dict(**overrides) -> dict:
    payload = {
        "schema": 1,
        "version": "0.1.0",
        "commit": COMMIT_A,
        "published_at": "2026-12-20T10:00:00Z",
        "urgent": False,
        "ledger_schema": len(MIGRATIONS),
        "minimum_reader_version": max(step.minimum_reader_version for step in MIGRATIONS),
        "requirements_url": "https://github.com/Ascending-AI/cobox/releases/download/v0.1.0/requirements.txt",
        "requirements_sha256": SHA256_A,
    }
    payload.update(overrides)
    return payload


def test_verify_minisign_accepts_prehashed_ed_and_rejects_legacy_ed() -> None:
    key_id = b"\x11\x22\x33\x44\x55\x66\x77\x88"
    priv, pub_b64 = _make_key(key_id)
    payload = b'{"schema": 1, "version": "0.1.0"}\n'
    trusted = f"version=0.1.0 commit={COMMIT_A}"

    sig_prehashed = sign_minisign(
        payload,
        priv,
        key_id,
        trusted_comment=trusted,
        prehashed=True,
    )
    assert verify_minisign(payload, sig_prehashed, [pub_b64]) == trusted

    # 2-line .pub format also parses and verifies.
    pub_file = f"untrusted comment: minisign public key\n{pub_b64}\n"
    assert verify_minisign(payload, sig_prehashed, [pub_file]) == trusted

    # Legacy non-prehashed `Ed` signature MUST be rejected (ED-only hardening).
    sig_legacy = sign_minisign(
        payload,
        priv,
        key_id,
        trusted_comment=trusted,
        prehashed=False,
    )
    with pytest.raises(ReleaseVerificationError, match="only prehashed b'ED'"):
        verify_minisign(payload, sig_legacy, [pub_b64])


def test_verify_minisign_active_and_standby_key_rotation() -> None:
    active_priv, active_pub = _make_key(b"\x01" * 8)
    standby_priv, standby_pub = _make_key(b"\x02" * 8)
    keys = (active_pub, standby_pub)
    payload = b"release manifest bytes"

    sig_active = sign_minisign(payload, active_priv, b"\x01" * 8, trusted_comment="active")
    sig_standby = sign_minisign(payload, standby_priv, b"\x02" * 8, trusted_comment="standby")

    assert verify_minisign(payload, sig_active, keys) == "active"
    assert verify_minisign(payload, sig_standby, keys) == "standby"


def test_verify_minisign_fails_closed_on_empty_keys_wrong_id_and_tampering() -> None:
    key_id = b"\xaa" * 8
    priv, pub_b64 = _make_key(key_id)
    _, other_pub = _make_key(b"\xbb" * 8)
    payload = b"exact manifest bytes"
    sig_text = sign_minisign(
        payload, priv, key_id, trusted_comment=f"version=0.1.0 commit={COMMIT_A}"
    )

    # Empty pinned keys fail closed.
    with pytest.raises(ReleaseVerificationError, match="no release signing public keys are pinned"):
        verify_minisign(payload, sig_text, ())

    # Default RELEASE_PUBLIC_KEYS is empty until production key ceremony -> fails closed.
    assert release_signing.RELEASE_PUBLIC_KEYS == ()
    with pytest.raises(ReleaseVerificationError, match="no release signing public keys"):
        verify_minisign(payload, sig_text, release_signing.RELEASE_PUBLIC_KEYS)

    # Wrong key ID fails closed and names the hex key ID.
    with pytest.raises(ReleaseVerificationError, match=key_id.hex()):
        verify_minisign(payload, sig_text, [other_pub])

    # Same key ID but wrong key material fails payload verification.
    wrong_same_id_priv, wrong_same_id_pub = _make_key(key_id)
    assert wrong_same_id_priv != priv
    with pytest.raises(ReleaseVerificationError, match="payload signature is invalid"):
        verify_minisign(payload, sig_text, [wrong_same_id_pub])

    # Tampered payload fails closed.
    with pytest.raises(ReleaseVerificationError, match="payload signature is invalid"):
        verify_minisign(payload + b" ", sig_text, [pub_b64])

    # Tampered trusted comment fails global signature check.
    lines = sig_text.splitlines()
    tampered_comment = (
        "\n".join(
            [lines[0], lines[1], f"trusted comment: version=9.9.9 commit={COMMIT_A}", lines[3]]
        )
        + "\n"
    )
    with pytest.raises(ReleaseVerificationError, match="trusted comment signature is invalid"):
        verify_minisign(payload, tampered_comment, [pub_b64])


@pytest.mark.parametrize(
    "bad_sig",
    [
        "",
        "only one line\n",
        "bad header\nAAAA\ntrusted comment: x\nAAAA\n",
        "untrusted comment: ok\nnot-base64!!!\ntrusted comment: x\nAAAA\n",
        "untrusted comment: ok\n"
        + base64.b64encode(b"XX" + b"\x00" * 72).decode()
        + "\ntrusted comment: x\n"
        + base64.b64encode(b"\x00" * 64).decode()
        + "\n",
        "untrusted comment: ok\n"
        + base64.b64encode(b"ED" + b"\x00" * 10).decode()
        + "\ntrusted comment: x\n"
        + base64.b64encode(b"\x00" * 64).decode()
        + "\n",
    ],
)
def test_verify_minisign_rejects_malformed_signatures(bad_sig: str) -> None:
    _, pub_b64 = _make_key(b"\x00" * 8)
    with pytest.raises(ReleaseVerificationError):
        verify_minisign(b"payload", bad_sig, [pub_b64])


def test_parse_minisign_public_key_rejects_invalid_keys() -> None:
    for bad in ("", "not-base64!!!", base64.b64encode(b"short").decode()):
        with pytest.raises(ReleaseVerificationError, match="malformed minisign public key"):
            parse_minisign_public_key(bad)
    wrong_alg = base64.b64encode(b"XX" + b"\x00" * 40).decode()
    with pytest.raises(ReleaseVerificationError, match="unsupported minisign public key algorithm"):
        parse_minisign_public_key(wrong_alg)


def test_semver_parsing_precedence_and_validation() -> None:
    assert parse_semver("0.1.0") < parse_semver("0.2.0")
    assert parse_semver("0.2.0-rc.1") < parse_semver("0.2.0")
    assert parse_semver("0.2.0-alpha.1") < parse_semver("0.2.0-alpha.2")
    assert parse_semver("0.2.0-1") < parse_semver("0.2.0-alpha")
    assert parse_semver("0.2.0+build.1") == parse_semver("0.2.0+build.2")
    assert parse_semver("0.1.9") < parse_semver("0.2.0.dev3+g1234", allow_pep440_dev=True)
    assert parse_semver("0.2.0.dev3", allow_pep440_dev=True) < parse_semver("0.2.0")

    for bad in (
        "",
        "v0.1.0",
        "01.2.3",
        "1.2",
        "../1.0.0",
        "1.0.0/evil",
        "1.0.0\n",
        "1.0.0 ",
        "1.0.0\x00",
        "0.2.0.dev3",  # PEP 440 dev rejected for manifest SemVer
    ):
        with pytest.raises(ReleaseVerificationError, match="invalid SemVer"):
            parse_semver(bad)


def test_verify_trusted_comment_bindings() -> None:
    manifest = parse_release_manifest(json.dumps(_valid_manifest_dict()).encode())
    verify_trusted_comment(f"version=0.1.0 commit={COMMIT_A}", manifest)
    verify_trusted_comment("timestamp:1700000000\tfile:release.json\thashed", manifest)

    for bad_comment in (
        f"version=0.2.0 commit={COMMIT_A}",
        f"version=0.1.0 commit={COMMIT_B}",
        "version=0.1.0",
        f"commit={COMMIT_A}",
        f"version=0.1.0 version=0.1.0 commit={COMMIT_A}",
        "timestamp:1700000000\tfile:other.json\thashed",
    ):
        with pytest.raises(ReleaseVerificationError):
            verify_trusted_comment(bad_comment, manifest)


def test_parse_release_manifest_valid_and_invalid_cases() -> None:
    raw = json.dumps(
        _valid_manifest_dict(
            wheel_url="https://github.com/Ascending-AI/cobox/releases/download/v0.1.0/cobox-0.1.0-py3-none-any.whl",
            wheel_sha256=SHA256_B,
        )
    ).encode()
    manifest = parse_release_manifest(raw)
    assert manifest.schema == 1
    assert manifest.version == "0.1.0"
    assert manifest.commit == COMMIT_A
    assert manifest.published_at == datetime(2026, 12, 20, 10, 0, 0, tzinfo=UTC)
    assert manifest.urgent is False
    assert manifest.wheel_sha256 == SHA256_B

    # Custom allowed_base_url allows local HTTP test server URLs.
    local_raw = json.dumps(
        _valid_manifest_dict(
            requirements_url="http://127.0.0.1:9999/releases/download/v0.1.0/requirements.txt"
        )
    ).encode()
    with pytest.raises(ReleaseVerificationError, match="outside allowed origin"):
        parse_release_manifest(local_raw)
    local_manifest = parse_release_manifest(local_raw, allowed_base_url="http://127.0.0.1:9999")
    assert local_manifest.requirements_url.startswith("http://127.0.0.1:9999/")

    for bad_override, pattern in (
        ({"schema": 2}, "unsupported release manifest schema"),
        ({"schema": True}, "unsupported release manifest schema"),
        ({"version": ""}, "invalid SemVer"),
        ({"version": "../0.1.0"}, "invalid SemVer"),
        ({"commit": "not-a-sha"}, "commit"),
        ({"published_at": "2026-12-20T10:00:00"}, "timezone"),
        ({"urgent": "yes"}, "urgent"),
        ({"ledger_schema": 0}, "ledger_schema"),
        ({"ledger_schema": 5, "minimum_reader_version": 6}, "minimum_reader_version"),
        (
            {"requirements_url": "https://evil.example.com/requirements.txt"},
            "outside allowed origin",
        ),
        (
            {"requirements_url": "http://github.com/Ascending-AI/cobox/requirements.txt"},
            "outside allowed origin",
        ),
        (
            {"requirements_url": "https://github.com/Ascending-AI/cobox/req.txt\r\nX-Hdr: 1"},
            "whitespace or control characters",
        ),
        (
            {"requirements_url": "https://github.com/Ascending-AI/cobox/req .txt"},
            "whitespace or control characters",
        ),
        ({"requirements_sha256": "deadbeef"}, "requirements_sha256"),
        (
            {
                "wheel_url": "https://github.com/Ascending-AI/cobox/releases/download/v0.1.0/cobox.whl",
                "wheel_sha256": None,
            },
            "wheel_url and wheel_sha256",
        ),
    ):
        with pytest.raises(ReleaseVerificationError, match=pattern):
            parse_release_manifest(json.dumps(_valid_manifest_dict(**bad_override)).encode())


def test_build_release_manifest_and_sign_release_round_trip(tmp_path: Path) -> None:
    manifest_script = _load_script("build_release_manifest.py")
    sign_script = _load_script("sign_release.py")

    req_file = tmp_path / "requirements.txt"
    req_file.write_text("cobox==0.1.0 --hash=sha256:" + SHA256_B + "\n", encoding="utf-8")
    wheel_file = tmp_path / "cobox-0.1.0-py3-none-any.whl"
    wheel_file.write_bytes(b"fake-wheel-bytes")
    out_manifest = tmp_path / "release.json"

    assert (
        manifest_script.main(
            [
                "--version",
                "0.1.0",
                "--commit",
                COMMIT_A,
                "--repository",
                "Ascending-AI/cobox",
                "--requirements",
                str(req_file),
                "--wheel",
                str(wheel_file),
                "--published-at",
                "2026-12-22T08:00:00Z",
                "--output",
                str(out_manifest),
            ]
        )
        == 0
    )

    manifest_bytes = out_manifest.read_bytes()
    parsed = parse_release_manifest(manifest_bytes)
    assert parsed.ledger_schema == len(MIGRATIONS)
    assert parsed.minimum_reader_version == max(step.minimum_reader_version for step in MIGRATIONS)
    assert parsed.requirements_sha256 == hashlib.sha256(req_file.read_bytes()).hexdigest()
    assert parsed.wheel_sha256 == hashlib.sha256(wheel_file.read_bytes()).hexdigest()

    # Keygen creates secret key atomically with 0o600 and refuses overwrite (O_EXCL).
    secret_path = tmp_path / "release.key"
    public_path = tmp_path / "release.pub"
    assert (
        sign_script.main(
            [
                "--keygen",
                "--secret-out",
                str(secret_path),
                "--public-out",
                str(public_path),
            ]
        )
        == 0
    )
    assert stat.S_IMODE(secret_path.stat().st_mode) == 0o600
    with pytest.raises(FileExistsError):
        sign_script.main(["--keygen", "--secret-out", str(secret_path)])

    sig_path = tmp_path / "release.json.minisig"
    trusted_comment = f"version=0.1.0 commit={COMMIT_A}"
    assert (
        sign_script.main(
            [
                "--input",
                str(out_manifest),
                "--output",
                str(sig_path),
                "--trusted-comment",
                trusted_comment,
                "--secret-key-file",
                str(secret_path),
            ]
        )
        == 0
    )
    assert (
        verify_minisign(
            manifest_bytes,
            sig_path.read_text(encoding="utf-8"),
            [public_path.read_text(encoding="utf-8")],
        )
        == trusted_comment
    )

    # --verify-pinned fails closed when RELEASE_PUBLIC_KEYS is empty.
    with pytest.raises(ReleaseVerificationError, match="no release signing public keys"):
        sign_script.main(
            [
                "--input",
                str(out_manifest),
                "--output",
                str(sig_path),
                "--trusted-comment",
                trusted_comment,
                "--secret-key-file",
                str(secret_path),
                "--verify-pinned",
            ]
        )

    # Real `minisign 0.11 -G -W` writes all-zero 32-byte checksum when KDF is disabled.
    raw_priv = Ed25519PrivateKey.generate()
    seed = raw_priv.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption())
    pub_raw = raw_priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    zero_cksum_id = b"\x07" * 8
    raw_minisign_zero = (
        b"Ed"
        + b"\x00\x00"
        + b"B2"
        + (b"\x00" * 32)
        + (b"\x00" * 8)
        + (b"\x00" * 8)
        + zero_cksum_id
        + seed
        + pub_raw
        + (b"\x00" * 32)
    )
    zero_secret = (
        "untrusted comment: minisign unencrypted secret key\n"
        f"{base64.b64encode(raw_minisign_zero).decode('ascii')}\n"
    )
    zero_sig_path = tmp_path / "zero.minisig"
    zero_pub = sign_script.sign_file(
        out_manifest,
        zero_sig_path,
        secret_text=zero_secret,
        trusted_comment=trusted_comment,
        verify_pinned_keys=(encode_minisign_public_key(pub_raw, zero_cksum_id),),
    )
    assert zero_pub == encode_minisign_public_key(pub_raw, zero_cksum_id)

    # Non-zero invalid checksum is still rejected.
    raw_bad_cksum = raw_minisign_zero[:-32] + (b"\xff" * 32)
    with pytest.raises(ValueError, match="checksum mismatch"):
        sign_script.parse_secret_key(base64.b64encode(raw_bad_cksum).decode("ascii"))

    # Encrypted minisign secret key fails with `minisign -G -W` hint (no `-E`).
    raw_encrypted = b"Ed" + b"Sc" + raw_minisign_zero[4:]
    with pytest.raises(ValueError, match=r"minisign -G -W") as enc_err:
        sign_script.parse_secret_key(base64.b64encode(raw_encrypted).decode("ascii"))
    assert "-E" not in str(enc_err.value)

    # Compact cobox-ed25519 secret format also round-trips.
    compact_id = b"\x09" * 8
    compact_secret = f"cobox-ed25519:{compact_id.hex()}:{base64.b64encode(seed).decode()}"
    compact_sig_path = tmp_path / "compact.minisig"
    pub_b64 = sign_script.sign_file(
        out_manifest,
        compact_sig_path,
        secret_text=compact_secret,
        trusted_comment=trusted_comment,
    )
    assert pub_b64 == encode_minisign_public_key(pub_raw, compact_id)
    assert (
        verify_minisign(manifest_bytes, compact_sig_path.read_text(encoding="utf-8"), [pub_b64])
        == trusted_comment
    )
