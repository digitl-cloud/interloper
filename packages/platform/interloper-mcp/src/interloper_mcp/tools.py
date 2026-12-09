"""MCP tool registration: the toolkit's table and this surface's own tools, bound to the request's context.

Every toolkit tool takes a trailing ``organisation`` argument, the id of the
organisation the call acts in (see :func:`~interloper_mcp.context.get_ctx`).
This surface adds ``request_connection_setup``, which opens the app's
connection form for the user (as a URL elicitation where the client takes
one, otherwise as a link to hand them), and ``list_organisations``, which
lists the organisations a user can name. Each tool carries its title and
the MCP annotations a client keys its behaviour on (``readOnlyHint``,
``destructiveHint``, ``idempotentHint``, ``openWorldHint``), mapped from the
tool's effect; the spec's defaults are the pessimistic ones, so reads say so
explicitly. The writes are gated in
the toolkit on the caller's role there; the annotations only tell the client when
to ask the user first. A tool whose arguments carry credentials is not
registered: they would travel through the client.
"""

from __future__ import annotations

import inspect
from typing import Annotated, Literal
from uuid import UUID

from interloper_db import NotFoundError
from interloper_toolkit import TOOLS, Effect, ToolError, ToolkitContext, collection
from interloper_toolkit.models import ConnectionSetup
from mcp.server.mcpserver import Context, MCPServer
from mcp.types import (
    ElicitRequest,
    ElicitRequestURLParams,
    ElicitResult,
    InputRequiredResult,
    InputResponses,
    ToolAnnotations,
)
from mcp.types.version import is_version_at_least
from pydantic import BaseModel, Field

from interloper_mcp.context import get_ctx, organisations

Organisation = Annotated[
    str | None,
    Field(
        description="The id of the organisation the call acts in, from list_organisations; "
        "may be left out when you belong to exactly one."
    ),
]

ORGANISATION = inspect.Parameter("organisation", inspect.Parameter.KEYWORD_ONLY, default=None, annotation=Organisation)

SETUP_INPUT = "setup"
"""The key ``request_connection_setup`` asks for the form under, and reads the user's answer from."""

ANNOTATIONS: dict[Effect, ToolAnnotations] = {
    Effect.READ: ToolAnnotations(read_only_hint=True, open_world_hint=False),
    Effect.READ_PROVIDER: ToolAnnotations(read_only_hint=True, open_world_hint=True),
    Effect.EDIT: ToolAnnotations(
        read_only_hint=False, destructive_hint=False, idempotent_hint=True, open_world_hint=False
    ),
    Effect.CREATE: ToolAnnotations(
        read_only_hint=False, destructive_hint=False, idempotent_hint=False, open_world_hint=False
    ),
    Effect.LAUNCH: ToolAnnotations(
        read_only_hint=False, destructive_hint=False, idempotent_hint=False, open_world_hint=True
    ),
    Effect.CANCEL: ToolAnnotations(
        read_only_hint=False, destructive_hint=True, idempotent_hint=True, open_world_hint=False
    ),
    Effect.DELETE: ToolAnnotations(
        read_only_hint=False, destructive_hint=True, idempotent_hint=True, open_world_hint=False
    ),
}


class OrganisationEntry(BaseModel):
    """One organisation the user can name, with the role tool calls hold in it."""

    id: UUID
    key: str
    name: str
    role: str


class OrganisationList(BaseModel):
    """The organisations ``list_organisations`` returns."""

    status: Literal["success"] = "success"
    organisations: list[OrganisationEntry]


def list_organisations() -> OrganisationList:
    """List the organisations you belong to, with your role in each.

    Every other tool takes an `organisation` argument, the id of the
    organisation it acts in. It may be left out when you belong to exactly one.
    """
    return OrganisationList(
        organisations=[
            OrganisationEntry(id=org.id, key=org.key, name=org.name, role=role) for org, role in organisations()
        ]
    )


def request_connection_setup(
    context: Context,
    connection_key: str,
    name: str | None = None,
    organisation: Organisation = None,
) -> ConnectionSetup | ToolError | InputRequiredResult:
    """Open the app's connection form for the user, or hand them its link.

    A client that takes URL elicitation shows the form itself, and the call
    returns once the user is done with it; any other gets the link. The
    description the model reads is the toolkit's.

    Args:
        context: The MCP request, whose retry carries the setup asked for.
        connection_key: The connection definition to set up.
        name: A display name to prefill, or ``None``.
        organisation: The id of the organisation the call acts in.

    Returns:
        The setup with the form's link, the form to elicit, or, on the retry
        that follows it, the setup saying whether the connection now exists.
    """
    ctx = get_ctx(organisation)
    if isinstance(ctx, ToolError):
        return ctx
    if context.request_state is not None:
        return _reported(ConnectionSetup.model_validate_json(context.request_state), ctx, context.input_responses)
    setup = collection.request_connection_setup(ctx, connection_key, name)
    if isinstance(setup, ToolError) or setup.setup_url is None or not _takes_url_elicitation(context):
        return setup
    message = (
        f"Set up {setup.name or setup.connection_key} in interloper: its credentials go straight to interloper, "
        "never into this chat."
    )
    return InputRequiredResult(
        input_requests={
            SETUP_INPUT: ElicitRequest(params=ElicitRequestURLParams(message=message, url=setup.setup_url))
        },
        request_state=setup.model_dump_json(),
    )


def _takes_url_elicitation(context: Context) -> bool:
    """Whether the request's client takes a URL elicitation as an input request.

    Args:
        context: The MCP request.

    Returns:
        Whether the protocol has input requests (2026-07-28 on) and the
        client declared URL elicitation.
    """
    version = context.protocol_version
    capabilities = context.client_capabilities
    elicitation = capabilities.elicitation if capabilities is not None else None
    return (
        version is not None
        and is_version_at_least(version, "2026-07-28")
        and elicitation is not None
        and elicitation.url is not None
    )


def _reported(setup: ConnectionSetup, ctx: ToolkitContext, responses: InputResponses | None) -> ConnectionSetup:
    """The setup asked for, saying whether its connection now exists.

    The connection decides: a client may answer a completed form with
    ``cancel``, and an accepted one may still be open.

    Args:
        setup: The setup the first round asked for, from its sealed state.
        ctx: The call's context, in the organisation the setup was asked in.
        responses: The client's answers, the form's under ``SETUP_INPUT``.

    Returns:
        The setup with ``created`` set and the message the model acts on.
    """
    assert setup.connection_id is not None  # the first round elicits only with a link, which carries the id
    try:
        component = ctx.store.components.get(setup.connection_id, org_id=ctx.org_id)
    except NotFoundError:
        component = None
    created = component is not None and (component.kind, component.key) == ("connection", setup.connection_key)
    answer = (responses or {}).get(SETUP_INPUT)
    if created:
        message = "The connection exists. Verify it with check_connection."
    elif isinstance(answer, ElicitResult) and answer.action == "accept":
        message = (
            "The connection does not exist yet; the form may still be open. Verify with check_connection once the "
            "user says they are done."
        )
    else:
        message = (
            "The user did not complete the form. Never ask for the credentials in the chat; setup_url stays valid "
            "if they want to finish later."
        )
    return setup.model_copy(update={"created": created, "message": message})


def register_tools(mcp: MCPServer) -> None:
    """Register the interloper tools on the server.

    Args:
        mcp: The MCP server instance.
    """
    for tool in TOOLS:
        if tool.carries_secrets:
            continue
        mcp.add_tool(
            tool.bind(get_ctx, trailing=[ORGANISATION]),
            title=tool.title,
            description=tool.fn.__doc__,
            annotations=ANNOTATIONS[tool.effect],
        )
    mcp.add_tool(
        request_connection_setup,
        title="Request a connection setup",
        description=collection.request_connection_setup.__doc__,
        annotations=ANNOTATIONS[Effect.READ],
    )
    mcp.add_tool(
        list_organisations,
        title="List organisations",
        description=list_organisations.__doc__,
        annotations=ANNOTATIONS[Effect.READ],
    )
