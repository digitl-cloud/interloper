"""Tool behaviour over a real (in-memory) client-server session.

The properties under test: every tool carries the annotations a client keys
on and takes the organisation it acts in, the writes are gated on the
caller's role there, tool calls return the toolkit's structured results,
and everything is scoped to the named organisation.
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs, urlparse
from uuid import UUID

import interloper as il
import pytest
from interloper_db.store import Store
from interloper_toolkit import TOOLS as TOOLKIT_TOOLS
from mcp import Client
from mcp.client import ClientRequestContext
from mcp.client.client import ConnectMode
from mcp.client.session import ElicitationFnT
from mcp.server.mcpserver import MCPServer
from mcp.types import CallToolResult, ElicitRequestParams, ElicitRequestURLParams, ElicitResult, TextContent

from interloper_mcp.context import init_context, set_static_user
from interloper_mcp.server import create_mcp_server


def _result_dict(result: CallToolResult) -> dict[str, Any]:
    payload = result.structured_content
    if payload is None:
        content = result.content[0]
        assert isinstance(content, TextContent)
        payload = json.loads(content.text)
    # Union-typed returns are wrapped in a "result" envelope by MCPServer.
    return payload["result"] if set(payload) == {"result"} else payload


def _server(store: Store, catalog: il.Catalog, seeded: dict, role: str = "editor") -> MCPServer:
    store.members.update(seeded["org"].id, seeded["profile"].id, role)
    init_context(store, catalog)
    set_static_user(store.profiles.get(seeded["profile"].id))
    return create_mcp_server("https://app.example.com", store=None)


WRITES = {
    "create_connections",
    "update_component",
    "delete_component",
    "bind_relation",
    "unbind_relation",
    "create_source",
    "create_sources",
    "create_job",
    "toggle_job",
    "toggle_asset",
    "trigger_run",
    "retry_run",
    "cancel_run",
    "trigger_backfill",
    "cancel_backfill",
}


async def test_every_tool_is_titled_and_annotated(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded)) as client:
        tools = (await client.list_tools()).tools

    by_name = {t.name: t for t in tools}
    shared = {t.name for t in TOOLKIT_TOOLS}
    assert set(by_name) == shared | {"request_connection_setup", "list_organisations"}
    create = by_name["create_connections"].annotations
    assert create is not None and create.read_only_hint is False and create.idempotent_hint is False
    assert set(by_name) >= WRITES
    assert all(t.annotations is not None for t in tools)
    assert all(t.title for t in tools)
    assert by_name["trigger_run"].title == "Trigger a run"
    assert by_name["list_organisations"].title == "List organisations"
    reads = {name for name, t in by_name.items() if t.annotations and t.annotations.read_only_hint}
    assert reads == set(by_name) - WRITES
    cancel, check = by_name["cancel_backfill"].annotations, by_name["check_connection"].annotations
    delete = by_name["delete_component"].annotations
    assert cancel is not None and cancel.destructive_hint is True
    assert delete is not None and delete.destructive_hint is True
    assert check is not None and check.open_world_hint is True


async def test_a_viewer_token_is_refused_on_writes(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded, role="viewer")) as client:
        result = _result_dict(
            await client.call_tool("toggle_job", {"component_id": str(seeded["job_id"]), "enabled": False})
        )

    assert result == {
        "status": "error",
        "error": "Requires editor role or higher",
        "valid_values": None,
        "category": None,
        "used_by": None,
    }
    assert (store.components.get(seeded["job_id"]).config or {})["enabled"] is True


async def test_an_editor_token_writes(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded)) as client:
        result = _result_dict(
            await client.call_tool("toggle_job", {"component_id": str(seeded["job_id"]), "enabled": False})
        )

    assert result["status"] == "success"
    assert (store.components.get(seeded["job_id"]).config or {})["enabled"] is False


async def test_list_jobs_returns_seeded_job_scoped_to_org(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded)) as client:
        result = _result_dict(await client.call_tool("list_jobs", {}))

    assert result["status"] == "success"
    assert result["count"] == 1
    assert result["jobs"][0]["key"] == "daily_sync"  # the other org's job is invisible


async def test_list_recent_runs_returns_seeded_run(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded)) as client:
        result = _result_dict(await client.call_tool("list_recent_runs", {"status": "success"}))

    assert result["status"] == "success"
    assert result["count"] == 1
    assert result["runs"][0]["component"]["id"] == str(seeded["job_id"])


async def test_tool_errors_are_structured_not_raised(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded)) as client:
        result = _result_dict(await client.call_tool("run_stats", {"component_id": "not-a-uuid"}))

    assert result["status"] == "error"
    assert "error" in result


async def test_tools_declare_output_schemas(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded)) as client:
        tools = (await client.list_tools()).tools

    missing = [t.name for t in tools if not t.output_schema]
    assert missing == []
    # Spot-check a computed shape made it into the schema.
    job_health = next(t for t in tools if t.name == "job_health")
    assert "JobHealthRow" in str(job_health.output_schema)
    delete_impact = next(t for t in tools if t.name == "get_delete_impact")
    assert delete_impact.output_schema is not None
    assert delete_impact.output_schema["$defs"]["ComponentRef"]["required"] == [
        "id",
        "kind",
        "key",
        "source_key",
        "parent_id",
        "name",
    ]
    nesting = {
        "RunResponse": [
            "trigger_run",
            "retry_run",
            "cancel_run",
            "list_recent_runs",
            "get_run_detail",
            "list_failures",
        ],
        "BackfillResponse": ["trigger_backfill", "cancel_backfill", "list_backfills", "backfill_timeline"],
    }
    by_name = {t.name: t for t in tools}
    lacking = [
        (name, response)
        for response, names in nesting.items()
        for name in names
        if not {response, "ComponentRef"} <= set((by_name[name].output_schema or {}).get("$defs", {}))
    ]
    assert lacking == []


async def test_every_toolkit_tool_takes_an_optional_organisation(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded)) as client:
        tools = (await client.list_tools()).tools

    toolkit = [t for t in tools if t.name != "list_organisations"]
    assert all("organisation" in t.input_schema["properties"] for t in toolkit)
    assert not any("organisation" in t.input_schema.get("required", []) for t in toolkit)
    assert all("list_organisations" in t.input_schema["properties"]["organisation"]["description"] for t in toolkit)


async def test_a_named_organisation_scopes_the_call(store: Store, catalog: il.Catalog, seeded: dict):
    store.organisations.create(name="Globex", creator_id=seeded["profile"].id)

    async with Client(_server(store, catalog, seeded)) as client:
        omitted = _result_dict(await client.call_tool("list_jobs", {}))
        named = _result_dict(await client.call_tool("list_jobs", {"organisation": str(seeded["org"].id)}))

    assert omitted["status"] == "error"
    assert omitted["valid_values"] is not None and str(seeded["org"].id) in omitted["valid_values"]
    assert named["status"] == "success"
    assert [job["key"] for job in named["jobs"]] == ["daily_sync"]


async def test_list_organisations_lists_memberships_with_roles(store: Store, catalog: il.Catalog, seeded: dict):
    async with Client(_server(store, catalog, seeded, role="viewer")) as client:
        result = _result_dict(await client.call_tool("list_organisations", {}))

    assert result == {
        "status": "success",
        "organisations": [{"id": str(seeded["org"].id), "key": "acme", "name": "Acme", "role": "viewer"}],
    }


SETUP = {"connection_key": "setup_connection"}


async def _set_up(server: MCPServer, elicit: ElicitationFnT | None = None, mode: ConnectMode = "2026-07-28") -> dict:
    async with Client(server, mode=mode, elicitation_callback=elicit) as client:
        return _result_dict(await client.call_tool("request_connection_setup", SETUP))


def _asked_id(params: ElicitRequestParams) -> UUID:
    assert isinstance(params, ElicitRequestURLParams) and params.mode == "url"
    return UUID(parse_qs(urlparse(params.url).query)["id"][0])


def _link_id(result: dict) -> str:
    return parse_qs(urlparse(result["setup_url"]).query)["id"][0]


async def test_setup_elicits_the_form_and_reports_the_created_connection(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    asked: list[UUID] = []

    async def create_then_accept(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
        asked.append(_asked_id(params))
        store.components.create(seeded["org"].id, kind="connection", key="setup_connection", component_id=asked[0])
        return ElicitResult(action="accept")

    result = await _set_up(_server(store, setup_catalog, seeded), create_then_accept)

    assert result["created"] is True
    assert result["connection_id"] == str(asked[0])


async def test_retry_reports_a_connection_not_yet_created(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    async def accept(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
        _asked_id(params)
        return ElicitResult(action="accept")

    result = await _set_up(_server(store, setup_catalog, seeded), accept)

    assert result["created"] is False
    assert "check_connection" in result["message"]


async def test_retry_after_decline_says_not_to_ask_in_the_chat(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    async def decline(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
        _asked_id(params)
        return ElicitResult(action="decline")

    result = await _set_up(_server(store, setup_catalog, seeded), decline)

    assert result["created"] is False
    assert "Never ask" in result["message"]


async def test_retry_trusts_the_connection_over_the_action(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    # Claude Code answers a completed form with cancel: the row decides.
    async def create_then_cancel(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
        store.components.create(
            seeded["org"].id, kind="connection", key="setup_connection", component_id=_asked_id(params)
        )
        return ElicitResult(action="cancel")

    result = await _set_up(_server(store, setup_catalog, seeded), create_then_cancel)

    assert result["created"] is True


async def test_retry_ignores_a_component_that_is_not_this_connection(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    async def create_another_then_accept(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
        store.components.create(
            seeded["org"].id, kind="connection", key="other_connection", component_id=_asked_id(params)
        )
        return ElicitResult(action="accept")

    result = await _set_up(_server(store, setup_catalog, seeded), create_another_then_accept)

    assert result["created"] is False


async def test_a_client_without_url_elicitation_gets_the_link(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    result = await _set_up(_server(store, setup_catalog, seeded))

    assert result["created"] is None
    assert _link_id(result) == result["connection_id"]


async def test_a_legacy_client_gets_the_link(store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str):
    asked: list[ElicitRequestParams] = []

    async def record(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
        asked.append(params)
        return ElicitResult(action="decline")

    result = await _set_up(_server(store, setup_catalog, seeded), record, mode="legacy")

    assert asked == []
    assert _link_id(result) == result["connection_id"]


@pytest.mark.parametrize("external_url", [""], indirect=True)
async def test_setup_without_a_public_url_never_elicits(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    asked: list[ElicitRequestParams] = []

    async def record(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
        asked.append(params)
        return ElicitResult(action="decline")

    result = await _set_up(_server(store, setup_catalog, seeded), record)

    assert asked == []
    assert result["setup_url"] is None
