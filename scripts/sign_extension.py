#!/usr/bin/env python3
"""Sign DuckDB extensions and generate custom extension repository metadata.

Implements DuckDB 2.0+ RSA-2048 chunked SHA-256 signing:
  - Bytes before the final 256-byte signature slot are split into 1 MiB chunks.
  - Each chunk is hashed with SHA-256, the digests are concatenated, and hashed
    with SHA-256 again.
  - The 32-byte digest is signed with RSA-2048 (openssl pkeyutl -sign -pkeyopt digest:sha256).

Usage:
    # Sign an extension (private key from --key-file or DUCKDB_EXTENSION_SIGNING_PK env var):
    python3 scripts/sign_extension.py sign path/to/ext.duckdb_extension \
        --out repo/v2.0.1/osx_arm64/ext.duckdb_extension.gz

    # Generate repository metadata (.well-known/duckdb-extension-repo.json, .nojekyll, CNAME):
    python3 scripts/sign_extension.py repo-meta \
        --repo-dir repo \
        --repo-url https://duckdb.brunk.io \
        --pub-key signing_key.pub \
        --cname duckdb.brunk.io
"""

import argparse
import base64
import gzip
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

CHUNK_SIZE = 1024 * 1024
SIG_SIZE = 256


def compute_extension_hash(unsigned_bytes: bytes) -> bytes:
    """Compute DuckDB's 1 MiB chunked SHA-256 digest."""
    digests = b"".join(
        hashlib.sha256(unsigned_bytes[i : i + CHUNK_SIZE]).digest()
        for i in range(0, len(unsigned_bytes), CHUNK_SIZE)
    )
    return hashlib.sha256(digests).digest()


def load_private_key_pem(key_file: str | None) -> str:
    """Load PEM private key from file or DUCKDB_EXTENSION_SIGNING_PK env var."""
    if key_file:
        return Path(key_file).read_text().strip() + "\n"
    env_val = os.environ.get("DUCKDB_EXTENSION_SIGNING_PK", "").strip()
    if not env_val:
        sys.exit("Error: pass --key-file or set DUCKDB_EXTENSION_SIGNING_PK")
    if "BEGIN" not in env_val:
        # Allow base64-encoded PEM in CI secrets.
        env_val = base64.b64decode(env_val).decode("utf-8").strip()
    return env_val + "\n"


def load_public_key_pem(pub_key: str) -> str:
    """Load public key PEM from a file path or raw PEM/base64 string."""
    p = Path(pub_key)
    text = p.read_text().strip() if p.is_file() else pub_key.strip()
    if "BEGIN PUBLIC KEY" not in text:
        decoded = base64.b64decode(text).decode("utf-8").strip()
        if "BEGIN PUBLIC KEY" in decoded:
            text = decoded
        else:
            text = f"-----BEGIN PUBLIC KEY-----\n{text}\n-----END PUBLIC KEY-----"
    return text + "\n"


def public_key_fingerprint(pub_pem: str) -> str:
    """Compute DuckDB's sha256:<hex> fingerprint of the DER-encoded public key."""
    res = subprocess.run(
        ["openssl", "pkey", "-pubin", "-outform", "DER"],
        input=pub_pem.encode("utf-8"),
        capture_output=True,
        check=True,
    )
    return "sha256:" + hashlib.sha256(res.stdout).hexdigest()


def cmd_sign(args: argparse.Namespace) -> None:
    src = Path(args.extension)
    data = src.read_bytes()
    if len(data) <= 534:
        sys.exit(f"Error: {src} is too small ({len(data)} bytes) to contain a DuckDB metadata footer")

    unsigned = data[:-SIG_SIZE]
    digest = compute_extension_hash(unsigned)
    key_pem = load_private_key_pem(args.key_file)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        key_path = tmp_dir / "key.pem"
        pub_path = tmp_dir / "key.pub"
        hash_path = tmp_dir / "ext.hash"
        sig_path = tmp_dir / "ext.sig"

        key_path.write_text(key_pem)
        os.chmod(key_path, 0o600)
        hash_path.write_bytes(digest)

        subprocess.run(
            [
                "openssl", "pkeyutl", "-sign",
                "-in", str(hash_path),
                "-inkey", str(key_path),
                "-pkeyopt", "digest:sha256",
                "-out", str(sig_path),
            ],
            check=True,
        )
        sig = sig_path.read_bytes()
        if len(sig) != SIG_SIZE:
            sys.exit(f"Error: expected {SIG_SIZE}-byte RSA-2048 signature, got {len(sig)} bytes")

        # Self-verify against derived public key.
        subprocess.run(
            ["openssl", "pkey", "-in", str(key_path), "-pubout", "-out", str(pub_path)],
            check=True,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            [
                "openssl", "pkeyutl", "-verify",
                "-in", str(hash_path),
                "-sigfile", str(sig_path),
                "-pubin", "-inkey", str(pub_path),
                "-pkeyopt", "digest:sha256",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        fp = public_key_fingerprint(pub_path.read_text())

    signed = unsigned + sig
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.suffix == ".gz":
        out.write_bytes(gzip.compress(signed, compresslevel=9))
    else:
        out.write_bytes(signed)

    print(f"Signed {src.name} -> {out} ({len(signed) / 1024:.0f} KiB raw, {out.stat().st_size / 1024:.0f} KiB out, {fp})")


def cmd_repo_meta(args: argparse.Namespace) -> None:
    repo_dir = Path(args.repo_dir)
    well_known = repo_dir / ".well-known"
    well_known.mkdir(parents=True, exist_ok=True)

    keys = [load_public_key_pem(k) for k in args.pub_key]
    meta = {
        "version": 1,
        "repository_url": args.repo_url.rstrip("/"),
        "signature_keys": keys,
    }
    meta_path = well_known / "duckdb-extension-repo.json"
    meta_path.write_text(json.dumps(meta, indent=2) + "\n")

    # Prevent GitHub Pages Jekyll from ignoring .well-known/.
    (repo_dir / ".nojekyll").write_text("")
    if args.cname:
        (repo_dir / "CNAME").write_text(args.cname.strip() + "\n")

    print(f"Wrote {meta_path}")
    for k in keys:
        print(f"  key fingerprint: {public_key_fingerprint(k)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Sign DuckDB extensions and write repo metadata")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_sign = sub.add_parser("sign", help="Sign a .duckdb_extension file")
    p_sign.add_argument("extension", help="Input .duckdb_extension (with metadata footer)")
    p_sign.add_argument("--out", required=True, help="Output path (.duckdb_extension or .duckdb_extension.gz)")
    p_sign.add_argument("--key-file", default=None, help="RSA-2048 private key PEM file (else DUCKDB_EXTENSION_SIGNING_PK)")
    p_sign.set_defaults(func=cmd_sign)

    p_meta = sub.add_parser("repo-meta", help="Write .well-known/duckdb-extension-repo.json")
    p_meta.add_argument("--repo-dir", required=True, help="Root directory of the extension repository")
    p_meta.add_argument("--repo-url", required=True, help="HTTPS URL of the repository (no trailing slash)")
    p_meta.add_argument("--pub-key", action="append", required=True, help="Public key PEM file or string (repeatable)")
    p_meta.add_argument("--cname", default=None, help="Optional GitHub Pages CNAME domain")
    p_meta.set_defaults(func=cmd_repo_meta)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
