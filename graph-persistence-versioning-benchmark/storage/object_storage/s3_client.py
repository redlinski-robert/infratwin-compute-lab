"""Cold storage backends for P09 & Stage IX: Local Compressed Store + Zero-Dep S3 SigV4 Client.

Uses Python standard library (`hashlib`, `hmac`, `urllib.request`, `http.client`) to speak
AWS S3 Signature V4 directly with the local `pgsty/silo` (MinIO-compatible) container
without requiring external `boto3` installation.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import http.client
import os
import shutil
import tempfile
import time
import urllib.parse
from pathlib import Path
from typing import Any


class LocalCompressedColdStore:
    """Atomic, SHA-256 verified local filesystem cold object store."""

    def __init__(self, root_dir: str | Path | None = None) -> None:
        base = Path(root_dir or os.environ.get("GB02_COLD_DIR") or (Path(tempfile.gettempdir()) / "gb02_cold_store"))
        self.root = base.resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _key_path(self, key: str) -> Path:
        safe = key.lstrip("/").replace("..", "_")
        p = (self.root / safe).resolve()
        if not str(p).startswith(str(self.root)):
            raise ValueError(f"Invalid cold storage key: {key}")
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def put_object(self, key: str, data: bytes) -> dict[str, Any]:
        t0 = time.perf_counter()
        sha = hashlib.sha256(data).hexdigest()
        dest = self._key_path(key)
        tmp = dest.with_suffix(dest.suffix + ".tmp")
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, dest)
        return {
            "key": key,
            "sha256": sha,
            "bytes": len(data),
            "ms": (time.perf_counter() - t0) * 1000.0,
        }

    def get_object(self, key: str, *, expected_sha256: str | None = None) -> tuple[bytes, float]:
        t0 = time.perf_counter()
        dest = self._key_path(key)
        data = dest.read_bytes()
        if expected_sha256:
            actual = hashlib.sha256(data).hexdigest()
            if actual != expected_sha256:
                raise ValueError(f"Cold store SHA-256 mismatch for {key}: expected {expected_sha256}, got {actual}")
        return data, (time.perf_counter() - t0) * 1000.0

    def delete_prefix(self, prefix: str) -> None:
        safe = prefix.lstrip("/").replace("..", "_")
        target = (self.root / safe).resolve()
        if target.exists() and str(target).startswith(str(self.root)):
            if target.is_dir():
                shutil.rmtree(target, ignore_errors=True)
            else:
                target.unlink(missing_ok=True)

    def total_bytes(self) -> int:
        total = 0
        if not self.root.exists():
            return 0
        for p in self.root.rglob("*"):
            if p.is_file():
                total += p.stat().st_size
        return total

    def clear_all(self) -> None:
        if self.root.exists():
            for child in self.root.iterdir():
                if child.is_dir():
                    shutil.rmtree(child, ignore_errors=True)
                else:
                    child.unlink(missing_ok=True)


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _signing_key(secret_key: str, datestamp: str, region: str, service: str) -> bytes:
    k_date = _sign(("AWS4" + secret_key).encode("utf-8"), datestamp)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, service)
    return _sign(k_service, "aws4_request")


class S3ColdStoreClient:
    """Minimal pure-stdlib AWS SigV4 path-style S3 client for local Silo/MinIO."""

    def __init__(
        self,
        endpoint: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        bucket: str = "gb02-cold",
        region: str = "us-east-1",
    ) -> None:
        self.endpoint = (endpoint or os.environ.get("GB02_S3_ENDPOINT", "http://silo:9000")).rstrip("/")
        self.access_key = access_key or os.environ.get("GB02_S3_ACCESS_KEY", "gb02silo")
        self.secret_key = secret_key or os.environ.get("GB02_S3_SECRET_KEY", "gb02silopass")
        self.bucket = bucket
        self.region = region
        parsed = urllib.parse.urlparse(self.endpoint)
        self.scheme = parsed.scheme or "http"
        self.host = parsed.hostname or "silo"
        self.port = parsed.port or (443 if self.scheme == "https" else 9000)
        self.host_header = f"{self.host}:{self.port}"
        self._known_sizes: dict[str, int] = {}

    def _request(self, method: str, path: str, body: bytes = b"", query: str = "") -> tuple[int, bytes]:
        now = dt.datetime.now(dt.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        datestamp = now.strftime("%Y%m%d")
        payload_hash = hashlib.sha256(body).hexdigest()

        canonical_uri = urllib.parse.quote(path, safe="/~-._")
        canonical_headers = (
            f"host:{self.host_header}\n"
            f"x-amz-content-sha256:{payload_hash}\n"
            f"x-amz-date:{amz_date}\n"
        )
        signed_headers = "host;x-amz-content-sha256;x-amz-date"
        canonical_request = "\n".join(
            [method, canonical_uri, query, canonical_headers, signed_headers, payload_hash]
        )
        credential_scope = f"{datestamp}/{self.region}/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        sig_key = _signing_key(self.secret_key, datestamp, self.region, "s3")
        signature = hmac.new(sig_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
        auth_header = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{credential_scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )
        headers = {
            "Host": self.host_header,
            "x-amz-date": amz_date,
            "x-amz-content-sha256": payload_hash,
            "Authorization": auth_header,
            "Content-Length": str(len(body)),
        }
        full_path = f"{canonical_uri}?{query}" if query else canonical_uri
        conn_cls = http.client.HTTPSConnection if self.scheme == "https" else http.client.HTTPConnection
        conn = conn_cls(self.host, self.port, timeout=15)
        try:
            conn.request(method, full_path, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, data
        finally:
            conn.close()

    def ensure_bucket(self) -> bool:
        status, _ = self._request("HEAD", f"/{self.bucket}")
        if status == 200:
            return True
        status, body = self._request("PUT", f"/{self.bucket}")
        if status in (200, 204, 409):
            return True
        raise RuntimeError(f"S3 bucket create failed ({status}): {body[:300]!r}")

    def is_available(self) -> bool:
        try:
            self.ensure_bucket()
            return True
        except Exception:
            return False

    def put_object(self, key: str, data: bytes) -> dict[str, Any]:
        t0 = time.perf_counter()
        sha = hashlib.sha256(data).hexdigest()
        clean_key = key.lstrip("/")
        status, body = self._request("PUT", f"/{self.bucket}/{clean_key}", body=data)
        if status not in (200, 201, 204):
            raise RuntimeError(f"S3 PUT /{self.bucket}/{clean_key} failed ({status}): {body[:300]!r}")
        self._known_sizes[clean_key] = len(data)
        return {
            "key": clean_key,
            "sha256": sha,
            "bytes": len(data),
            "ms": (time.perf_counter() - t0) * 1000.0,
        }

    def get_object(self, key: str, *, expected_sha256: str | None = None) -> tuple[bytes, float]:
        t0 = time.perf_counter()
        clean_key = key.lstrip("/")
        status, data = self._request("GET", f"/{self.bucket}/{clean_key}")
        if status != 200:
            raise RuntimeError(f"S3 GET /{self.bucket}/{clean_key} failed ({status}): {data[:300]!r}")
        if expected_sha256:
            actual = hashlib.sha256(data).hexdigest()
            if actual != expected_sha256:
                raise ValueError(f"S3 SHA-256 mismatch for {clean_key}: expected {expected_sha256}, got {actual}")
        return data, (time.perf_counter() - t0) * 1000.0

    def delete_object(self, key: str) -> None:
        clean_key = key.lstrip("/")
        self._request("DELETE", f"/{self.bucket}/{clean_key}")
        self._known_sizes.pop(clean_key, None)

    def total_bytes(self) -> int:
        return sum(self._known_sizes.values())

    def clear_known(self) -> None:
        for k in list(self._known_sizes.keys()):
            try:
                self.delete_object(k)
            except Exception:
                pass
        self._known_sizes.clear()
