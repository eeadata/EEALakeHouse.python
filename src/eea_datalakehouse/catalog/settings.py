"""Which catalog backend a notebook uses, and its connection settings.

``EEA_CATALOG_BACKEND`` picks the backend: ``polaris`` or ``dremio``. Unset,
it is ``polaris`` when ``POLARIS_URI`` is set and ``dremio`` otherwise, so a
kernel that only has the Dremio variables keeps working unchanged.

Polaris settings use the names the JupyterLab kernel receives in the EEA
Lakehouse stack (``POLARIS_URI``, ``POLARIS_CATALOG``, ``KEYCLOAK_ACCESS_TOKEN``,
``S3_ENDPOINT``, …). Where the stack's ``local-stack/.env`` spells a setting
differently, that name is read as a fallback (``POLARIS_CATALOG_NAME``,
``POLARIS_ROOT_CLIENT_ID``, ``POLARIS_CATALOG_S3_*``, …), so a debugger run
can load that file as it is. See `PolarisSettings` for the full list.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from .client import DREMIO_ROOT

Backend = Literal["polaris", "dremio"]
BACKENDS: tuple[Backend, ...] = ("polaris", "dremio")

DEFAULT_POLARIS_CATALOG = "eea_lakehouse"
DEFAULT_INGEST_PREFIX = "_ingestion"
DEFAULT_ROLE_ARN = "arn:aws:iam:::role/eea-datalakehouse"
DEFAULT_FLIGHT_PORT = 8815
_TRUE = ("1", "true", "yes", "on")


class SettingsError(RuntimeError):
    """A backend setting is missing or invalid; the message names the variable."""


def _get(environ: Mapping[str, str], *names: str) -> str:
    """The first of `names` set to a non-blank value in `environ`, stripped; ``""`` if none."""
    for name in names:
        value = (environ.get(name) or "").strip()
        if value:
            return value
    return ""


def backend_name(environ: Mapping[str, str] | None = None) -> Backend:
    """``EEA_CATALOG_BACKEND``, or the backend the environment implies (module docstring)."""
    env = os.environ if environ is None else environ
    chosen = _get(env, "EEA_CATALOG_BACKEND").lower()
    if not chosen:
        return "polaris" if _get(env, "POLARIS_URI") else "dremio"
    if chosen not in BACKENDS:
        raise SettingsError(
            f"EEA_CATALOG_BACKEND={chosen!r} is not a catalog backend — use one of: "
            + ", ".join(BACKENDS)
        )
    return chosen


def polaris_catalog_name(environ: Mapping[str, str] | None = None) -> str:
    """The Polaris catalog's name (``POLARIS_CATALOG``/``POLARIS_CATALOG_NAME``,
    default ``eea_lakehouse``) — the root of every `%catalog` path on Polaris."""
    env = os.environ if environ is None else environ
    return _get(env, "POLARIS_CATALOG", "POLARIS_CATALOG_NAME") or DEFAULT_POLARIS_CATALOG


def lakehouse_ca_file(environ: Mapping[str, str] | None = None) -> str | None:
    """The CA certificate that signs the lakehouse's HTTPS endpoints (its gateway, Trino),
    when they use their own: ``LAKEHOUSE_CA_FILE``, else ``TRINO_CA_FILE`` (where the
    stack mounts it in JupyterLab: ``/etc/lakehouse-ca/ca.crt``) — when that file is
    there. None: the system's CAs (a path that is set but missing is not an error: the
    same environment runs where the file isn't mounted)."""
    env = os.environ if environ is None else environ
    path = _get(env, "LAKEHOUSE_CA_FILE", "TRINO_CA_FILE")
    path = os.path.expanduser(path) if path else ""
    return path if path and os.path.isfile(path) else None


def tls_verify(ca_file: str | None) -> str | bool:
    """What httpx's ``verify`` takes: the CA file when there is one, else the system's."""
    return ca_file or True


def user_token(environ: Mapping[str, str] | None = None) -> str | None:
    """The signed-in user's Keycloak access token (``KEYCLOAK_ACCESS_TOKEN``), or None.

    Read on every call, not once: the Kubernetes deployment refreshes it in the
    server's environment, and a kernel started later sees the new one. After
    `keycloak.login()` it is that session's token, renewed before it expires."""
    if environ is None:
        from . import keycloak  # here, not at the top: keycloak imports this module

        if keycloak.active():
            return keycloak.current_token()
    env = os.environ if environ is None else environ
    return _get(env, "KEYCLOAK_ACCESS_TOKEN") or None


@dataclass(frozen=True)
class DremioSettings:
    """``DREMIO_BASE_URL``, ``DREMIO_TOKEN`` (a PAT) and ``DREMIO_USERNAME`` (for Flight)."""

    base_url: str
    token: str
    username: str | None
    root: str = DREMIO_ROOT

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> DremioSettings:
        env = os.environ if environ is None else environ
        base_url = _get(env, "DREMIO_BASE_URL")
        token = _get(env, "DREMIO_TOKEN")
        if not base_url or not token:
            raise SettingsError(
                "%catalog needs DREMIO_BASE_URL and DREMIO_TOKEN set in the kernel environment"
            )
        return cls(base_url=base_url, token=token, username=_get(env, "DREMIO_USERNAME") or None)


def _with_scheme(endpoint: str) -> str:
    """``host:port`` (the stack's ``S3_ENDPOINT`` shape) as ``http://host:port``."""
    return endpoint if "://" in endpoint else f"http://{endpoint}"


@dataclass(frozen=True)
class PolarisSettings:
    """Everything the Polaris backend reads from the environment.

    Each setting, its variable (the ``local-stack/.env`` fallback in brackets)
    and its default:

    - ``uri``: ``POLARIS_URI``; without it, ``http://localhost:<POLARIS_HOST_PORT>
      /api/catalog`` when ``POLARIS_HOST_PORT`` is set — otherwise an error.
    - ``catalog``: ``POLARIS_CATALOG`` (``POLARIS_CATALOG_NAME``); ``eea_lakehouse``.
      Also the root of every `%catalog` path.
    - ``client_id``/``client_secret``: ``POLARIS_CLIENT_ID``/``POLARIS_CLIENT_SECRET``
      (``POLARIS_ROOT_CLIENT_ID``/``POLARIS_ROOT_CLIENT_SECRET``) — only used when
      there is no user token.
    - ``vended_credentials``: ``POLARIS_VENDED_CREDENTIALS``; off.
    - ``s3_endpoint``: ``S3_ENDPOINT`` (``POLARIS_CATALOG_S3_ENDPOINT_URL`` plus
      ``POLARIS_CATALOG_S3_ENDPOINT_PORT``); ``http://localhost:<RUSTFS_API_PORT|9100>``.
    - ``s3_region``: ``AWS_REGION`` (``POLARIS_CATALOG_S3_REGION``); ``us-east-1``.
    - ``s3_access_key``/``s3_secret_key``: ``RUSTFS_ACCESS_KEY``/``RUSTFS_SECRET_KEY``
      (``POLARIS_CATALOG_S3_ACCESS_KEY_ID``/``POLARIS_CATALOG_S3_SECRET_ACCESS_KEY``) —
      the static key, used when vended credentials are off or STS fails.
    - ``ingest_bucket``: ``POLARIS_CATALOG_S3_BUCKET``; the target namespace's bucket.
    - ``ingest_prefix``: ``POLARIS_INGEST_S3_PREFIX``; ``_ingestion``.
    - ``role_arn``: ``RUSTFS_ROLE_ARN``; ``arn:aws:iam:::role/eea-datalakehouse``.
    - ``flight_host``/``flight_port``: ``FLIGHT_HOST``/``FLIGHT_HOST_PORT``; empty
      (``%gpkg`` then reads through the kernel's DuckDB) / ``8815``.
    - ``dds_base_url``: ``DDS_BASE_URL`` — the Document Service, which `publish`
      sends public files through.
    - ``ca_file``: ``LAKEHOUSE_CA_FILE`` (``TRINO_CA_FILE``) — the CA of the stack's
      HTTPS gateway, when it has its own; trusted for Polaris, DuckDB and DDS.

    The user's own identity, ``KEYCLOAK_ACCESS_TOKEN``, is not stored here —
    see `user_token`, read on every request.
    """

    uri: str
    catalog: str = DEFAULT_POLARIS_CATALOG
    client_id: str = ""
    client_secret: str = ""
    vended_credentials: bool = False
    s3_endpoint: str = "http://localhost:9100"
    s3_region: str = "us-east-1"
    s3_access_key: str = ""
    s3_secret_key: str = ""
    ingest_bucket: str = ""
    ingest_prefix: str = DEFAULT_INGEST_PREFIX
    role_arn: str = DEFAULT_ROLE_ARN
    flight_host: str = ""
    flight_port: int = DEFAULT_FLIGHT_PORT
    dds_base_url: str = ""
    ca_file: str | None = None

    @property
    def root(self) -> str:
        """The first segment of every absolute `%catalog` path: the catalog's name."""
        return self.catalog

    @property
    def flight_location(self) -> str:
        return f"grpc://{self.flight_host or 'localhost'}:{self.flight_port}"

    @property
    def flight_configured(self) -> bool:
        """Whether ``FLIGHT_HOST`` names an Arrow Flight gateway. Without one,
        ``%gpkg`` reads through the kernel's own DuckDB instead."""
        return bool(self.flight_host)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> PolarisSettings:
        env = os.environ if environ is None else environ
        uri = _get(env, "POLARIS_URI")
        if not uri and _get(env, "POLARIS_HOST_PORT"):
            uri = f"http://localhost:{_get(env, 'POLARIS_HOST_PORT')}/api/catalog"
        if not uri:
            raise SettingsError(
                "%catalog on Polaris needs POLARIS_URI (e.g. http://localhost:8181/api/catalog) "
                "set in the kernel environment"
            )
        s3_endpoint = _get(env, "S3_ENDPOINT")
        if not s3_endpoint and _get(env, "POLARIS_CATALOG_S3_ENDPOINT_URL"):
            # local-stack/.env splits it: a URL, and optionally its port on its own.
            s3_endpoint = _get(env, "POLARIS_CATALOG_S3_ENDPOINT_URL").rstrip("/")
            port_only = _get(env, "POLARIS_CATALOG_S3_ENDPOINT_PORT")
            if port_only and ":" not in s3_endpoint.split("://", 1)[-1]:
                s3_endpoint = f"{s3_endpoint}:{port_only}"
        if not s3_endpoint:
            s3_endpoint = f"localhost:{_get(env, 'RUSTFS_API_PORT') or '9100'}"
        flight_port = _get(env, "FLIGHT_HOST_PORT")
        try:
            port = int(flight_port) if flight_port else DEFAULT_FLIGHT_PORT
        except ValueError:
            raise SettingsError(f"FLIGHT_HOST_PORT={flight_port!r} is not a port number") from None
        return cls(
            uri=uri.rstrip("/"),
            catalog=polaris_catalog_name(env),
            client_id=_get(env, "POLARIS_CLIENT_ID", "POLARIS_ROOT_CLIENT_ID"),
            client_secret=_get(env, "POLARIS_CLIENT_SECRET", "POLARIS_ROOT_CLIENT_SECRET"),
            vended_credentials=_get(env, "POLARIS_VENDED_CREDENTIALS").lower() in _TRUE,
            s3_endpoint=_with_scheme(s3_endpoint).rstrip("/"),
            s3_region=_get(env, "AWS_REGION", "POLARIS_CATALOG_S3_REGION") or "us-east-1",
            s3_access_key=_get(env, "RUSTFS_ACCESS_KEY", "POLARIS_CATALOG_S3_ACCESS_KEY_ID"),
            s3_secret_key=_get(env, "RUSTFS_SECRET_KEY", "POLARIS_CATALOG_S3_SECRET_ACCESS_KEY"),
            ingest_bucket=_get(env, "POLARIS_CATALOG_S3_BUCKET"),
            ingest_prefix=_get(env, "POLARIS_INGEST_S3_PREFIX").strip("/") or DEFAULT_INGEST_PREFIX,
            role_arn=_get(env, "RUSTFS_ROLE_ARN") or DEFAULT_ROLE_ARN,
            flight_host=_get(env, "FLIGHT_HOST"),
            flight_port=port,
            dds_base_url=_get(env, "DDS_BASE_URL").rstrip("/"),
            ca_file=lakehouse_ca_file(env),
        )
