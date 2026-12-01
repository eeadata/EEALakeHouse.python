from __future__ import annotations

from typing import Any

import pytest

from eea_datalakehouse.catalog.settings import (
    DremioSettings,
    PolarisSettings,
    SettingsError,
    backend_name,
    user_token,
)


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, "dremio"),
        ({"DREMIO_BASE_URL": "https://dremio"}, "dremio"),
        ({"POLARIS_URI": "http://polaris:8181/api/catalog"}, "polaris"),
        ({"POLARIS_URI": "http://p/api/catalog", "EEA_CATALOG_BACKEND": "dremio"}, "dremio"),
        ({"EEA_CATALOG_BACKEND": " Polaris "}, "polaris"),
        ({"POLARIS_URI": "  "}, "dremio"),
    ],
)
def test_backend_name(env: dict[str, str], expected: str) -> None:
    assert backend_name(env) == expected


def test_backend_name_rejects_an_unknown_backend() -> None:
    with pytest.raises(SettingsError, match="EEA_CATALOG_BACKEND='trino'"):
        backend_name({"EEA_CATALOG_BACKEND": "trino"})


def test_dremio_settings_need_url_and_token() -> None:
    with pytest.raises(SettingsError, match="DREMIO_BASE_URL and DREMIO_TOKEN"):
        DremioSettings.from_env({"DREMIO_BASE_URL": "https://dremio"})
    settings = DremioSettings.from_env(
        {"DREMIO_BASE_URL": "https://dremio", "DREMIO_TOKEN": "pat", "DREMIO_USERNAME": "ana"}
    )
    assert (settings.base_url, settings.token, settings.username, settings.root) == (
        "https://dremio",
        "pat",
        "ana",
        "catalog",
    )


def test_polaris_settings_need_a_uri() -> None:
    with pytest.raises(SettingsError, match="POLARIS_URI"):
        PolarisSettings.from_env({})


def test_polaris_settings_kernel_names() -> None:
    settings = PolarisSettings.from_env(
        {
            "POLARIS_URI": "http://polaris:8181/api/catalog/",
            "POLARIS_CATALOG": "lake",
            "POLARIS_CLIENT_ID": "root",
            "POLARIS_CLIENT_SECRET": "s3cr3t",
            "POLARIS_VENDED_CREDENTIALS": "true",
            "S3_ENDPOINT": "rustfs:9000",
            "AWS_REGION": "eu-west-1",
            "RUSTFS_ACCESS_KEY": "ak",
            "RUSTFS_SECRET_KEY": "sk",
            "POLARIS_CATALOG_S3_BUCKET": "dh-test-catalog",
            "POLARIS_INGEST_S3_PREFIX": "/_staging/",
            "RUSTFS_ROLE_ARN": "arn:aws:iam:::role/x",
            "FLIGHT_HOST": "flight",
            "FLIGHT_HOST_PORT": "9815",
        }
    )
    assert settings == PolarisSettings(
        uri="http://polaris:8181/api/catalog",
        catalog="lake",
        client_id="root",
        client_secret="s3cr3t",
        vended_credentials=True,
        s3_endpoint="http://rustfs:9000",
        s3_region="eu-west-1",
        s3_access_key="ak",
        s3_secret_key="sk",
        ingest_bucket="dh-test-catalog",
        ingest_prefix="_staging",
        role_arn="arn:aws:iam:::role/x",
        flight_host="flight",
        flight_port=9815,
    )
    assert settings.root == "lake"
    assert settings.flight_location == "grpc://flight:9815"


def test_polaris_settings_fall_back_to_local_stack_env_names() -> None:
    """local-stack/.env, loaded as it is (no POLARIS_URI there)."""
    settings = PolarisSettings.from_env(
        {
            "POLARIS_HOST_PORT": "8181",
            "POLARIS_CATALOG_NAME": "eea_lakehouse",
            "POLARIS_ROOT_CLIENT_ID": "root",
            "POLARIS_ROOT_CLIENT_SECRET": "secret",
            "POLARIS_CATALOG_S3_ENDPOINT_URL": "http://rustfs.local",
            "POLARIS_CATALOG_S3_ENDPOINT_PORT": "9100",
            "POLARIS_CATALOG_S3_REGION": "us-east-1",
            "POLARIS_CATALOG_S3_ACCESS_KEY_ID": "ak",
            "POLARIS_CATALOG_S3_SECRET_ACCESS_KEY": "sk",
        }
    )
    assert settings.uri == "http://localhost:8181/api/catalog"
    assert settings.catalog == "eea_lakehouse"
    assert (settings.client_id, settings.client_secret) == ("root", "secret")
    assert settings.s3_endpoint == "http://rustfs.local:9100"
    assert (settings.s3_access_key, settings.s3_secret_key) == ("ak", "sk")


def test_polaris_settings_defaults() -> None:
    settings = PolarisSettings.from_env(
        {"POLARIS_URI": "http://p/api/catalog", "RUSTFS_API_PORT": "9200"}
    )
    assert settings.catalog == "eea_lakehouse"
    assert settings.s3_endpoint == "http://localhost:9200"
    assert settings.vended_credentials is False
    assert settings.ingest_prefix == "_ingestion"
    assert settings.flight_location == "grpc://localhost:8815"


def test_kernel_name_wins_over_local_stack_name() -> None:
    settings = PolarisSettings.from_env(
        {
            "POLARIS_URI": "http://p/api/catalog",
            "POLARIS_CATALOG": "kernel",
            "POLARIS_CATALOG_NAME": "dotenv",
            "S3_ENDPOINT": "kernel:9000",
            "POLARIS_CATALOG_S3_ENDPOINT_URL": "http://dotenv:9100",
        }
    )
    assert (settings.catalog, settings.s3_endpoint) == ("kernel", "http://kernel:9000")


def test_bad_flight_port() -> None:
    with pytest.raises(SettingsError, match="FLIGHT_HOST_PORT"):
        PolarisSettings.from_env({"POLARIS_URI": "http://p", "FLIGHT_HOST_PORT": "x"})


def test_user_token() -> None:
    assert user_token({}) is None
    assert user_token({"KEYCLOAK_ACCESS_TOKEN": " jwt "}) == "jwt"


def test_lakehouse_ca_file(tmp_path: Any) -> None:
    from eea_datalakehouse.catalog.settings import lakehouse_ca_file, tls_verify

    a, b = tmp_path / "a.crt", tmp_path / "b.crt"
    a.write_text("ca"), b.write_text("ca")
    assert lakehouse_ca_file({}) is None
    assert lakehouse_ca_file({"TRINO_CA_FILE": str(b)}) == str(b)
    assert lakehouse_ca_file({"LAKEHOUSE_CA_FILE": str(a), "TRINO_CA_FILE": str(b)}) == str(a)
    settings = PolarisSettings.from_env({"POLARIS_URI": "https://g", "LAKEHOUSE_CA_FILE": str(a)})
    assert settings.ca_file == str(a)
    assert tls_verify(None) is True
    assert tls_verify(str(a)) == str(a)


def test_a_ca_file_that_is_not_there_is_ignored() -> None:
    """The JupyterLab pod sets TRINO_CA_FILE=/etc/lakehouse-ca/ca.crt; where that file
    isn't mounted, the system's CAs apply rather than every connection failing."""
    from eea_datalakehouse.catalog.settings import lakehouse_ca_file

    assert lakehouse_ca_file({"TRINO_CA_FILE": "/nonexistent/ca.crt"}) is None
