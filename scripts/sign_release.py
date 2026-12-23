"""Pure-Python minisign Ed25519 key generator and release manifest signer."""

from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import os
import sys
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from cobox.core.release_signing import (  # noqa: E402
    RELEASE_PUBLIC_KEYS,
    encode_minisign_public_key,
    parse_release_manifest,
    sign_minisign,
    verify_minisign,
    verify_trusted_comment,
)

_ALG_ED = b"Ed"
_KDF_NONE = b"\x00\x00"
_CKSUM_BLAKE2B = b"B2"
_ZERO_CKSUM = b"\x00" * 32
_COMPACT_PREFIX = "cobox-ed25519:"


def generate_keypair() -> tuple[str, str, bytes]:
    """Generate an unencrypted minisign Ed25519 keypair.

    Returns `(secret_key_text, public_key_b64, key_id_bytes)`.
    """
    private_key = Ed25519PrivateKey.generate()
    seed = private_key.private_bytes(
        encoding=Encoding.Raw,
        format=PrivateFormat.Raw,
        encryption_algorithm=NoEncryption(),
    )
    pub_bytes = private_key.public_key().public_bytes(
        encoding=Encoding.Raw,
        format=PublicFormat.Raw,
    )
    key_id = os.urandom(8)
    sk = seed + pub_bytes
    checksum = hashlib.blake2b(_ALG_ED + key_id + sk, digest_size=32).digest()
    raw_secret = (
        _ALG_ED
        + _KDF_NONE
        + _CKSUM_BLAKE2B
        + (b"\x00" * 32)  # kdf_salt
        + (b"\x00" * 8)  # kdf_opslimit
        + (b"\x00" * 8)  # kdf_memlimit
        + key_id
        + sk
        + checksum
    )
    secret_text = (
        f"untrusted comment: cobox minisign unencrypted secret key {key_id.hex()}\n"
        f"{base64.b64encode(raw_secret).decode('ascii')}\n"
    )
    public_b64 = encode_minisign_public_key(pub_bytes, key_id)
    return secret_text, public_b64, key_id


def parse_secret_key(secret_text: str) -> tuple[Ed25519PrivateKey, bytes]:
    """Parse an unencrypted minisign `.key` or `cobox-ed25519:<id_hex>:<seed_b64>` string."""
    cleaned = secret_text.strip()
    if not cleaned:
        raise ValueError("secret key is empty")

    if cleaned.startswith(_COMPACT_PREFIX):
        rest = cleaned[len(_COMPACT_PREFIX) :]
        key_id_hex, sep, seed_b64 = rest.partition(":")
        if not sep or len(key_id_hex) != 16:
            raise ValueError("invalid compact cobox-ed25519 secret key format")
        key_id = bytes.fromhex(key_id_hex)
        seed = base64.b64decode(seed_b64.strip(), validate=True)
        if len(seed) != 32:
            raise ValueError(f"expected 32-byte Ed25519 seed, got {len(seed)}")
        return Ed25519PrivateKey.from_private_bytes(seed), key_id

    lines = [line.strip() for line in cleaned.splitlines() if line.strip()]
    if len(lines) == 2 and lines[0].startswith("untrusted comment:"):
        encoded = lines[1]
    elif len(lines) == 1:
        encoded = lines[0]
    else:
        raise ValueError("invalid minisign secret key format: expected 1 or 2 lines")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError) as error:
        raise ValueError(f"invalid minisign secret key base64: {error}") from error
    if len(raw) != 158:
        raise ValueError(f"expected 158-byte minisign secret key, got {len(raw)}")
    sig_alg = raw[0:2]
    kdf_alg = raw[2:4]
    cksum_alg = raw[4:6]
    if sig_alg != _ALG_ED:
        raise ValueError(f"unsupported minisign secret key algorithm {sig_alg!r}")
    if kdf_alg != _KDF_NONE:
        raise ValueError(
            "encrypted minisign secret keys are not supported in non-interactive CI; "
            "generate an unencrypted Ed25519 key with `scripts/sign_release.py --keygen` "
            "or `minisign -G -W` and store it in a protected GitHub Actions environment secret"
        )
    if cksum_alg != _CKSUM_BLAKE2B:
        raise ValueError(f"unsupported minisign checksum algorithm {cksum_alg!r}")
    key_id = raw[54:62]
    sk = raw[62:126]
    expected_cksum = raw[126:158]
    # `minisign 0.11 -G -W` writes an all-zero checksum when KDF is disabled; accept either
    # all-zero or the exact BLAKE2b-256 checksum over (sig_alg || key_id || sk).
    if expected_cksum != _ZERO_CKSUM:
        actual_cksum = hashlib.blake2b(sig_alg + key_id + sk, digest_size=32).digest()
        if actual_cksum != expected_cksum:
            raise ValueError("minisign secret key checksum mismatch")
    private_key = Ed25519PrivateKey.from_private_bytes(sk[:32])
    derived_pub = private_key.public_key().public_bytes(
        encoding=Encoding.Raw, format=PublicFormat.Raw
    )
    if derived_pub != sk[32:64]:
        raise ValueError("minisign secret key public bytes do not match seed")
    return private_key, key_id


def write_secret_key_exclusive(path: Path, secret_text: str) -> None:
    """Create a secret key file atomically with mode 0600, refusing to overwrite existing files."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(secret_text)


def sign_file(
    input_path: Path,
    output_path: Path,
    *,
    secret_text: str,
    trusted_comment: str,
    untrusted_comment: str = "signature from cobox release key",
    prehashed: bool = True,
    verify_pinned_keys: tuple[str, ...] | None = None,
) -> str:
    """Sign `input_path`, self-verify, and write the `.minisig` signature to `output_path`."""
    private_key, key_id = parse_secret_key(secret_text)
    payload = input_path.read_bytes()
    sig_text = sign_minisign(
        payload,
        private_key,
        key_id,
        trusted_comment=trusted_comment,
        untrusted_comment=untrusted_comment,
        prehashed=prehashed,
    )
    pub_bytes = private_key.public_key().public_bytes(
        encoding=Encoding.Raw, format=PublicFormat.Raw
    )
    pub_b64 = encode_minisign_public_key(pub_bytes, key_id)
    verified_comment = verify_minisign(payload, sig_text, [pub_b64])
    if verified_comment != trusted_comment:
        raise RuntimeError("self-verification trusted comment mismatch")
    if verify_pinned_keys is not None:
        pinned_comment = verify_minisign(payload, sig_text, verify_pinned_keys)
        manifest = parse_release_manifest(payload)
        verify_trusted_comment(pinned_comment, manifest)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(sig_text, encoding="utf-8")
    return pub_b64


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Sign cobox release manifests with minisign Ed25519."
    )
    parser.add_argument("--keygen", action="store_true", help="Generate a new Ed25519 keypair")
    parser.add_argument("--secret-out", type=Path, help="Output file for --keygen secret key")
    parser.add_argument("--public-out", type=Path, help="Output file for --keygen public key")
    parser.add_argument("--input", type=Path, help="Input file to sign (e.g. dist/release.json)")
    parser.add_argument(
        "--output", type=Path, help="Output signature path (e.g. dist/release.json.minisig)"
    )
    parser.add_argument("--trusted-comment", help="Signed minisign trusted comment")
    parser.add_argument(
        "--verify-pinned",
        action="store_true",
        help="Verify generated signature against RELEASE_PUBLIC_KEYS in release_signing.py",
    )
    parser.add_argument(
        "--secret-key-env",
        default="MINISIGN_SECRET_KEY",
        help="Environment variable holding the secret key (default: MINISIGN_SECRET_KEY)",
    )
    parser.add_argument("--secret-key-file", type=Path, help="File holding the secret key")
    args = parser.parse_args(argv)

    if args.keygen:
        secret_text, public_b64, key_id = generate_keypair()
        if args.secret_out:
            write_secret_key_exclusive(args.secret_out, secret_text)
        if args.public_out:
            args.public_out.parent.mkdir(parents=True, exist_ok=True)
            args.public_out.write_text(
                f"untrusted comment: cobox minisign public key {key_id.hex()}\n{public_b64}\n",
                encoding="utf-8",
            )
        print(f"key_id={key_id.hex()}")
        print(f"public_key={public_b64}")
        return 0

    if not args.input or not args.output or not args.trusted_comment:
        parser.error("signing requires --input, --output, and --trusted-comment")
    if args.secret_key_file:
        secret_text = args.secret_key_file.read_text(encoding="utf-8")
    else:
        secret_text = os.environ.get(args.secret_key_env, "")
        if not secret_text.strip():
            raise SystemExit(
                f"error: secret key environment variable {args.secret_key_env} is unset or empty"
            )
    pub_b64 = sign_file(
        args.input,
        args.output,
        secret_text=secret_text,
        trusted_comment=args.trusted_comment,
        verify_pinned_keys=RELEASE_PUBLIC_KEYS if args.verify_pinned else None,
    )
    print(f"signed {args.input} -> {args.output} (public_key={pub_b64})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
