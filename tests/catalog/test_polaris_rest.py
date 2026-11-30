from __future__ import annotations

import json

import httpx
import pytest
import respx

from eea_datalakehouse.catalog.errors import CatalogAuthError, CatalogOperationError
from eea_datalakehouse.catalog.polaris_rest import (
    PolarisHttpError,
    PolarisNotFoundError,
    PolarisRestClient,
    ns_param,
)
from eea_datalakehouse.catalog.settings import PolarisSettings

URI = "http://polaris.test/api/catalog"
V1 = f"{URI}/v1/eea_lakehouse"
GENERIC = f"{URI}/polaris/v1/eea_lakehouse"
SETTINGS = PolarisSettings(uri=URI, client_id="root", client_secret="s3cr3t")


def _client(
    token: str | None = "user-jwt", settings: PolarisSettings = SETTINGS
) -> PolarisRestClient:
    return PolarisRestClient(settings, token_provider=lambda: token)


def _config(prefix: str | None = "eea_lakehouse") -> None:
    overrides = {"prefix": prefix} if prefix else {}
    respx.get(f"{URI}/v1/config").mock(
        return_value=httpx.Response(200, json={"defaults": {}, "overrides": overrides})
    )


def test_ns_param_joins_with_unit_separator_and_encodes() -> None:
    assert ns_param(["water", "bwd", "draft"]) == "water%1Fbwd%1Fdraft"


# -- authentication ------------------------------------------------------------


@respx.mock
def test_user_token_is_sent_as_bearer() -> None:
    _config()
    route = respx.get(f"{V1}/namespaces").mock(
        return_value=httpx.Response(200, json={"namespaces": [["water"], ["air"]]})
    )

    assert _client().list_namespaces() == [["water"], ["air"]]
    assert route.calls[0].request.headers["Authorization"] == "Bearer user-jwt"


@respx.mock
def test_without_user_token_mints_client_credentials_once() -> None:
    _config()
    mint = respx.post(f"{URI}/v1/oauth/tokens").mock(
        return_value=httpx.Response(200, json={"access_token": "minted", "expires_in": 3600})
    )
    route = respx.get(f"{V1}/namespaces").mock(
        return_value=httpx.Response(200, json={"namespaces": []})
    )
    client = _client(token=None)

    client.list_namespaces()
    client.list_namespaces()

    assert mint.call_count == 1
    form = dict(x.split("=") for x in mint.calls[0].request.content.decode().split("&"))
    assert form["grant_type"] == "client_credentials"
    assert form["client_id"] == "root"
    assert form["scope"] == "PRINCIPAL_ROLE%3AALL"
    assert route.calls[-1].request.headers["Authorization"] == "Bearer minted"


@respx.mock
def test_a_refused_minted_token_is_minted_again_once() -> None:
    _config()
    respx.post(f"{URI}/v1/oauth/tokens").mock(
        side_effect=[
            httpx.Response(200, json={"access_token": "old"}),
            httpx.Response(200, json={"access_token": "new"}),
        ]
    )
    route = respx.get(f"{V1}/namespaces").mock(
        side_effect=[httpx.Response(401), httpx.Response(200, json={"namespaces": [["a"]]})]
    )

    assert _client(token=None).list_namespaces() == [["a"]]
    assert route.calls[-1].request.headers["Authorization"] == "Bearer new"


def test_no_identity_at_all_is_an_auth_error() -> None:
    client = _client(token=None, settings=PolarisSettings(uri=URI))
    with pytest.raises(CatalogAuthError, match="KEYCLOAK_ACCESS_TOKEN"):
        client.token()


@respx.mock
def test_refused_client_credentials_is_an_auth_error() -> None:
    respx.post(f"{URI}/v1/oauth/tokens").mock(
        return_value=httpx.Response(401, json={"error_description": "bad secret"})
    )
    with pytest.raises(CatalogAuthError, match="bad secret"):
        _client(token=None).token()


@respx.mock
def test_expired_user_token_says_to_sign_in_again() -> None:
    _config()
    respx.get(f"{V1}/namespaces").mock(
        return_value=httpx.Response(401, json={"error": {"message": "token expired"}})
    )
    with pytest.raises(CatalogAuthError, match="token expired.*sign in to JupyterHub again"):
        _client().list_namespaces()


@respx.mock
def test_forbidden_is_an_auth_error_with_polaris_message() -> None:
    _config()
    respx.post(f"{V1}/namespaces").mock(
        return_value=httpx.Response(
            403, json={"error": {"message": "Principal 'ana' is not authorized"}}
        )
    )
    with pytest.raises(CatalogAuthError, match="not authorized"):
        _client().create_namespace(["water"])


# -- prefix --------------------------------------------------------------------


@respx.mock
def test_prefix_comes_from_config_and_is_asked_once() -> None:
    config = respx.get(f"{URI}/v1/config").mock(
        return_value=httpx.Response(200, json={"overrides": {"prefix": "lake_prefix"}})
    )
    respx.get(f"{URI}/v1/lake_prefix/namespaces").mock(
        return_value=httpx.Response(200, json={"namespaces": []})
    )
    client = _client()

    client.list_namespaces()
    client.list_namespaces()

    assert config.call_count == 1
    assert config.calls[0].request.url.params["warehouse"] == "eea_lakehouse"


@respx.mock
def test_prefix_falls_back_to_the_catalog_name() -> None:
    _config(prefix=None)
    respx.get(f"{V1}/namespaces").mock(return_value=httpx.Response(200, json={"namespaces": []}))

    assert _client().list_namespaces() == []


# -- namespaces ------------------------------------------------------------------


@respx.mock
def test_list_namespaces_below_a_parent_follows_pages() -> None:
    _config()
    route = respx.get(f"{V1}/namespaces").mock(
        side_effect=[
            httpx.Response(200, json={"namespaces": [["water", "bwd"]], "next-page-token": "p2"}),
            httpx.Response(200, json={"namespaces": [["water", "uwwtd"]]}),
        ]
    )

    assert _client().list_namespaces(["water"]) == [["water", "bwd"], ["water", "uwwtd"]]
    assert route.calls[0].request.url.params["parent"] == "water"
    assert route.calls[1].request.url.params["pageToken"] == "p2"


@respx.mock
def test_namespace_exists_uses_head() -> None:
    _config()
    respx.head(f"{V1}/namespaces/water%1Fbwd").mock(return_value=httpx.Response(204))
    respx.head(f"{V1}/namespaces/water%1Fnope").mock(return_value=httpx.Response(404))
    client = _client()

    assert client.namespace_exists(["water", "bwd"]) is True
    assert client.namespace_exists(["water", "nope"]) is False
    assert client.namespace_exists([]) is False


@respx.mock
def test_namespace_exists_does_not_hide_a_refusal() -> None:
    _config()
    respx.head(f"{V1}/namespaces/water").mock(return_value=httpx.Response(401))
    with pytest.raises(CatalogAuthError):
        _client().namespace_exists(["water"])


@respx.mock
def test_create_namespace_reports_whether_it_was_created() -> None:
    _config()
    route = respx.post(f"{V1}/namespaces").mock(
        side_effect=[
            httpx.Response(200, json={"namespace": ["water"], "properties": {}}),
            httpx.Response(409, json={"error": {"message": "Namespace already exists"}}),
        ]
    )
    client = _client()

    assert client.create_namespace(["water"], {"owner": "ana"}) is True
    assert client.create_namespace(["water"]) is False
    assert json.loads(route.calls[0].request.content) == {
        "namespace": ["water"],
        "properties": {"owner": "ana"},
    }


@respx.mock
def test_namespace_properties_and_their_update() -> None:
    _config()
    respx.get(f"{V1}/namespaces/water").mock(
        return_value=httpx.Response(
            200, json={"namespace": ["water"], "properties": {"wiki": "# Water\n"}}
        )
    )
    update = respx.post(f"{V1}/namespaces/water/properties").mock(
        return_value=httpx.Response(200, json={"updated": ["tags"], "removed": ["wiki"]})
    )
    client = _client()

    assert client.namespace_properties(["water"]) == {"wiki": "# Water\n"}
    client.update_namespace_properties(["water"], {"tags": "public"}, ["wiki"])
    assert json.loads(update.calls[0].request.content) == {
        "updates": {"tags": "public"},
        "removals": ["wiki"],
    }


@respx.mock
def test_missing_namespace_is_not_found() -> None:
    _config()
    respx.get(f"{V1}/namespaces/nope").mock(
        return_value=httpx.Response(
            404, json={"error": {"message": "Namespace does not exist: nope"}}
        )
    )
    with pytest.raises(PolarisNotFoundError, match="does not exist"):
        _client().namespace_properties(["nope"])


@respx.mock
def test_drop_namespace() -> None:
    _config()
    route = respx.delete(f"{V1}/namespaces/water%1Fbwd").mock(return_value=httpx.Response(204))
    _client().drop_namespace(["water", "bwd"])
    assert route.called


@respx.mock
def test_other_failures_carry_the_status() -> None:
    _config()
    respx.delete(f"{V1}/namespaces/water").mock(
        return_value=httpx.Response(400, json={"error": {"message": "Namespace is not empty"}})
    )
    with pytest.raises(PolarisHttpError, match="not empty") as caught:
        _client().drop_namespace(["water"])
    assert caught.value.status == 400


@respx.mock
def test_unreachable_polaris_is_a_clear_error() -> None:
    respx.get(f"{URI}/v1/config").mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(CatalogOperationError, match="can't be reached"):
        _client().list_namespaces()


# -- tables and views ----------------------------------------------------------------


@respx.mock
def test_list_tables_and_views() -> None:
    _config()
    respx.get(f"{V1}/namespaces/water%1Fbwd/tables").mock(
        return_value=httpx.Response(
            200, json={"identifiers": [{"namespace": ["water", "bwd"], "name": "stations"}]}
        )
    )
    respx.get(f"{V1}/namespaces/water%1Fbwd/views").mock(
        return_value=httpx.Response(
            200, json={"identifiers": [{"namespace": ["water", "bwd"], "name": "latest"}]}
        )
    )
    client = _client()

    assert client.list_tables(["water", "bwd"]) == ["stations"]
    assert client.list_views(["water", "bwd"]) == ["latest"]


@respx.mock
@pytest.mark.parametrize("status", [400, 404, 501])
def test_views_not_offered_list_as_empty(status: int) -> None:
    _config()
    respx.get(f"{V1}/namespaces/water/views").mock(return_value=httpx.Response(status))
    assert _client().list_views(["water"]) == []


@respx.mock
def test_views_refused_is_still_an_auth_error() -> None:
    _config()
    respx.get(f"{V1}/namespaces/water/views").mock(return_value=httpx.Response(403))
    with pytest.raises(CatalogAuthError):
        _client().list_views(["water"])


@respx.mock
def test_table_and_view_exists() -> None:
    _config()
    respx.head(f"{V1}/namespaces/water/tables/t").mock(return_value=httpx.Response(204))
    respx.head(f"{V1}/namespaces/water/views/t").mock(return_value=httpx.Response(404))
    respx.head(f"{V1}/namespaces/water/views/v").mock(return_value=httpx.Response(501))
    client = _client()

    assert client.table_exists(["water"], "t") is True
    assert client.view_exists(["water"], "t") is False
    assert client.view_exists(["water"], "v") is False


@respx.mock
def test_load_table_and_view_return_the_metadata() -> None:
    _config()
    respx.get(f"{V1}/namespaces/water/tables/t").mock(
        return_value=httpx.Response(200, json={"metadata": {"format-version": 2}})
    )
    respx.get(f"{V1}/namespaces/water/views/v").mock(
        return_value=httpx.Response(200, json={"metadata": {"current-version-id": 1}})
    )
    client = _client()

    assert client.load_table(["water"], "t") == {"format-version": 2}
    assert client.load_view(["water"], "v") == {"current-version-id": 1}


@respx.mock
def test_drop_table_purges_by_default() -> None:
    _config()
    route = respx.delete(f"{V1}/namespaces/water/tables/t").mock(return_value=httpx.Response(204))
    client = _client()

    client.drop_table(["water"], "t")
    client.drop_table(["water"], "t", purge=False)

    assert route.calls[0].request.url.params["purgeRequested"] == "true"
    assert "purgeRequested" not in route.calls[1].request.url.params


@respx.mock
def test_create_view_registers_sql_and_schema() -> None:
    _config()
    route = respx.post(f"{V1}/namespaces/water%1Fbwd/views").mock(
        return_value=httpx.Response(200, json={"metadata": {}})
    )
    fields = [{"id": 1, "name": "id", "type": "long", "required": False}]

    _client().create_view(
        ["water", "bwd"],
        "latest",
        sql='SELECT * FROM eea_lakehouse."water.bwd.versions.v1"."t"',
        fields=fields,
        default_namespace=["water", "bwd"],
        properties={"tags": "public"},
    )

    body = json.loads(route.calls[0].request.content)
    assert body["name"] == "latest"
    assert body["schema"] == {"type": "struct", "schema-id": 0, "fields": fields}
    assert body["view-version"]["representations"] == [
        {
            "type": "sql",
            "sql": 'SELECT * FROM eea_lakehouse."water.bwd.versions.v1"."t"',
            "dialect": "duckdb",
        }
    ]
    assert body["view-version"]["default-namespace"] == ["water", "bwd"]
    assert body["properties"] == {"tags": "public"}


@respx.mock
def test_table_properties_commit() -> None:
    _config()
    route = respx.post(f"{V1}/namespaces/water/tables/t").mock(
        return_value=httpx.Response(200, json={"metadata": {}})
    )
    client = _client()

    client.update_table_properties(["water"], "t", {"wiki": "text"}, ["old"])
    client.update_table_properties(["water"], "t")  # nothing to change: no call

    assert route.call_count == 1
    assert json.loads(route.calls[0].request.content) == {
        "requirements": [],
        "updates": [
            {"action": "set-properties", "updates": {"wiki": "text"}},
            {"action": "remove-properties", "removals": ["old"]},
        ],
    }


@respx.mock
def test_view_properties_commit() -> None:
    _config()
    route = respx.post(f"{V1}/namespaces/water/views/v").mock(
        return_value=httpx.Response(200, json={"metadata": {}})
    )
    _client().update_view_properties(["water"], "v", removals=["wiki"])
    assert json.loads(route.calls[0].request.content)["updates"] == [
        {"action": "remove-properties", "removals": ["wiki"]}
    ]


# -- generic tables --------------------------------------------------------------------


@respx.mock
def test_generic_tables_round_trip() -> None:
    _config()
    respx.get(f"{GENERIC}/namespaces/water/generic-tables").mock(
        return_value=httpx.Response(
            200, json={"identifiers": [{"namespace": ["water"], "name": "p"}]}
        )
    )
    respx.get(f"{GENERIC}/namespaces/water/generic-tables/p").mock(
        return_value=httpx.Response(
            200,
            json={"table": {"name": "p", "format": "parquet", "base-location": "s3://b/water/p/"}},
        )
    )
    create = respx.post(f"{GENERIC}/namespaces/water/generic-tables").mock(
        return_value=httpx.Response(200, json={"table": {}})
    )
    drop = respx.delete(f"{GENERIC}/namespaces/water/generic-tables/p").mock(
        return_value=httpx.Response(204)
    )
    client = _client()

    assert client.list_generic(["water"]) == ["p"]
    assert client.load_generic(["water"], "p")["base-location"] == "s3://b/water/p/"
    client.create_generic(
        ["water"], "q", fmt="parquet", base_location="s3://b/water/q/", properties={"a": "b"}
    )
    client.drop_generic(["water"], "p")

    assert json.loads(create.calls[0].request.content) == {
        "name": "q",
        "format": "parquet",
        "doc": None,
        "properties": {"a": "b"},
        "base-location": "s3://b/water/q/",
    }
    assert drop.called


@respx.mock
@pytest.mark.parametrize("status", [400, 404, 501])
def test_generic_tables_not_offered_list_as_empty(status: int) -> None:
    _config()
    respx.get(f"{GENERIC}/namespaces/water/generic-tables").mock(
        return_value=httpx.Response(status)
    )
    assert _client().list_generic(["water"]) == []


@respx.mock
def test_a_gateway_that_blocks_client_credential_tokens_says_so() -> None:
    respx.post(f"{URI}/v1/oauth/tokens").mock(return_value=httpx.Response(404))
    with pytest.raises(CatalogAuthError, match="does not issue Polaris client-credential tokens"):
        _client(token=None).token()
