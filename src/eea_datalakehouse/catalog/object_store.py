"""`ObjectStore` — the Polaris catalog's own object store (RustFS), from this kernel.

Used by `%ingest` on Polaris to upload files before they are promoted to Iceberg
(or registered as a read-only Parquet table), and to delete them afterwards.

**Credentials** (`s3_credentials`), first that works:

1. the signed-in user's own temporary keys: STS ``AssumeRoleWithWebIdentity``
   with ``KEYCLOAK_ACCESS_TOKEN`` against the store's endpoint (role
   ``RUSTFS_ROLE_ARN``) — what the Flight gateway and the Document Service do,
   so RustFS' own policy for that user applies;
2. the static key (``RUSTFS_ACCESS_KEY``/``RUSTFS_SECRET_KEY``), when STS is
   not available — the local stack's RustFS has no OIDC provider configured yet.

Files are addressed by ``s3://bucket/key`` URLs. pyarrow's S3 filesystem does
the work (path-style addressing, as RustFS needs).
"""

from __future__ import annotations

import base64
import json
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from pyarrow import fs as pafs

from .errors import CatalogAuthError, CatalogOperationError
from .settings import PolarisSettings, user_token

_STS_NS = {"sts": "https://sts.amazonaws.com/doc/2011-06-15/"}
_STS_SECONDS = 3600


@dataclass(frozen=True)
class S3Credentials:
    access_key: str
    secret_key: str
    session_token: str | None = None
    source: str = "static"  # "sts" (the user's own) or "static" (the shared key)
    note: str = ""  # why STS was not used, when it wasn't

    def __repr__(self) -> str:  # never the secrets
        return f"S3Credentials(source={self.source!r})"


def token_username(token: str | None) -> str | None:
    """``preferred_username`` from a Keycloak JWT (not verified: only a name for paths)."""
    if not token:
        return None
    try:
        payload = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except (IndexError, ValueError):
        return None
    name = claims.get("preferred_username") or claims.get("sub")
    return str(name) if name else None


def _assume_role(settings: PolarisSettings, token: str, http: httpx.Client) -> S3Credentials:
    name = token_username(token) or "user"
    response = http.post(
        settings.s3_endpoint,
        data={
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "RoleArn": settings.role_arn,
            "RoleSessionName": f"eea-datalakehouse-{name}"[:64],
            "WebIdentityToken": token,
            "DurationSeconds": str(_STS_SECONDS),
        },
    )
    if response.status_code >= 400:
        raise CatalogAuthError(f"STS refused ({response.status_code}): {response.text[:300]}")
    root = ET.fromstring(response.text)
    creds = root.find(".//sts:Credentials", _STS_NS)
    if creds is None:
        raise CatalogAuthError("STS answered without credentials")

    def value(tag: str) -> str:
        found = creds.find(f"sts:{tag}", _STS_NS)
        if found is None or not found.text:
            raise CatalogAuthError(f"STS answered without {tag}")
        return found.text

    return S3Credentials(
        value("AccessKeyId"), value("SecretAccessKey"), value("SessionToken"), source="sts"
    )


def s3_credentials(
    settings: PolarisSettings,
    *,
    token_provider: Callable[[], str | None] = user_token,
    http: httpx.Client | None = None,
) -> S3Credentials:
    """Credentials for the object store — see the module docstring."""
    token = token_provider()
    problem = "no Keycloak token (KEYCLOAK_ACCESS_TOKEN)"
    if token:
        client = http or httpx.Client(timeout=30)
        try:
            return _assume_role(settings, token, client)
        except (CatalogAuthError, httpx.HTTPError, ET.ParseError) as exc:
            problem = f"your own keys could not be had from STS: {exc}"
        finally:
            if http is None:
                client.close()
    if settings.s3_access_key and settings.s3_secret_key:
        return S3Credentials(settings.s3_access_key, settings.s3_secret_key, note=problem)
    raise CatalogAuthError(
        f"no credentials for the object store at {settings.s3_endpoint}: {problem}, and "
        "RUSTFS_ACCESS_KEY/RUSTFS_SECRET_KEY are not set"
    )


def split_url(url: str) -> tuple[str, str]:
    """``s3://bucket/a/b`` → ``("bucket", "a/b")``."""
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ("s3", "s3a") or not parsed.netloc:
        raise CatalogOperationError(f"not an S3 location: {url!r}")
    return parsed.netloc, parsed.path.lstrip("/")


@dataclass(frozen=True)
class StoredFile:
    url: str
    size: int


class ObjectStore:
    """Upload, list and delete files in the catalog's object store.

    `filesystem` lets a test pass its own (any pyarrow filesystem whose paths are
    ``bucket/key``)."""

    def __init__(
        self,
        settings: PolarisSettings,
        credentials: S3Credentials,
        *,
        filesystem: Any = None,
    ) -> None:
        self.credentials = credentials
        if filesystem is None:
            scheme, _, host = settings.s3_endpoint.partition("://")
            filesystem = pafs.S3FileSystem(
                access_key=credentials.access_key,
                secret_key=credentials.secret_key,
                session_token=credentials.session_token,
                endpoint_override=host or scheme,
                scheme=scheme if host else "http",
                region=settings.s3_region,
                force_virtual_addressing=False,
            )
        self._fs = filesystem

    def upload(self, local: Path, url: str) -> None:
        bucket, key = split_url(url)
        if not isinstance(self._fs, pafs.S3FileSystem):
            # A plain filesystem (tests) needs the folder; S3 has none to make.
            self._fs.create_dir(f"{bucket}/{key}".rsplit("/", 1)[0], recursive=True)
        try:
            pafs.copy_files(
                str(local),
                f"{bucket}/{key}",
                source_filesystem=pafs.LocalFileSystem(),
                destination_filesystem=self._fs,
            )
        except OSError as exc:
            raise CatalogOperationError(f"could not upload {local.name} to {url}: {exc}") from exc

    def bucket_exists(self, url: str) -> bool:
        """Whether the bucket of `url` is there (listing a missing one finds nothing,
        which can't be told from an empty folder)."""
        bucket, _ = split_url(url)
        try:
            return bool(self._fs.get_file_info(bucket).type != pafs.FileType.NotFound)
        except OSError as exc:
            # Keys limited to some prefixes (a user's own) may not ask about the bucket
            # itself: refused means it is there, just not for this question.
            if any(
                word in str(exc) for word in ("ACCESS_DENIED", "AccessDenied", "Forbidden", "403")
            ):
                return True
            raise CatalogOperationError(f"could not check the bucket {bucket!r}: {exc}") from exc

    def list(self, prefix_url: str) -> list[StoredFile]:
        """Every file under the folder `prefix_url`, at any depth."""
        bucket, key = split_url(prefix_url)
        selector = pafs.FileSelector(
            f"{bucket}/{key.rstrip('/')}", recursive=True, allow_not_found=True
        )
        try:
            infos = self._fs.get_file_info(selector)
        except OSError as exc:
            raise CatalogOperationError(f"could not list {prefix_url}: {exc}") from exc
        return sorted(
            (
                StoredFile(f"s3://{info.path}", int(info.size or 0))
                for info in infos
                if info.type == pafs.FileType.File
            ),
            key=lambda f: f.url,
        )

    def remove_folder(self, folder_url: str, *, up_to: str | None = None) -> None:
        """Delete the folder `folder_url` with everything in it, then each parent that
        is left empty, up to and including `up_to` (a parent of it).

        Deleting files one by one is not enough on S3: pyarrow keeps a "folder" in
        existence by writing an empty marker object for it when its last file goes,
        so a staging area would leave its folders behind."""
        current = folder_url.rstrip("/")
        stop = up_to.rstrip("/") if up_to else current
        if current != stop and not current.startswith(f"{stop}/"):
            raise ValueError(f"{up_to!r} is not a parent of {folder_url!r}")
        while True:
            bucket, key = split_url(current)
            if not key:
                return  # never the bucket itself
            if current != folder_url.rstrip("/") and self.list(f"{current}/"):
                return  # something else is still there (another run's staging)
            try:
                self._fs.delete_dir(f"{bucket}/{key}")
            except FileNotFoundError:
                pass
            except OSError as exc:
                raise CatalogOperationError(f"could not delete {current}/: {exc}") from exc
            if current == stop:
                return
            current = current.rsplit("/", 1)[0]

    def delete(self, urls: Sequence[str]) -> None:
        for url in urls:
            bucket, key = split_url(url)
            try:
                self._fs.delete_file(f"{bucket}/{key}")
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise CatalogOperationError(f"could not delete {url}: {exc}") from exc
