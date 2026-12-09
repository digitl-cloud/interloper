"""Collection tools: the org's component instances.

Generic over component kinds, mirroring the framework's component
architecture: one lister, one editor, one deleter and the relation binders
for any kind (sensitive kinds project identity-only and refuse config
edits, driven by ``KINDS``), plus the connection operations that are
irreducibly kind-specific. Credentials never transit the model on the normal path:
``request_connection_setup`` hands the user to the app's secure form, and
the browser submits credentials to the API directly.
"""

from __future__ import annotations

import logging
from typing import Any
from urllib.parse import urlencode
from uuid import UUID, uuid4

from interloper.component import KINDS
from interloper.connection import Connection
from interloper.errors import CatalogKeyError, ConfigError, InterloperError
from interloper.oauth import OAuthAppCredentials
from interloper.settings import ServerSettings
from interloper_db import ComponentLoadError, ComponentQuery, InUseError, NotFoundError

from interloper_toolkit.authz import requires_role
from interloper_toolkit.context import ToolkitContext
from interloper_toolkit.models import (
    BindResult,
    ComponentCounts,
    ComponentDeleted,
    ComponentDeleteImpact,
    ComponentList,
    ComponentRef,
    ComponentSummary,
    ComponentUpdated,
    ConnectionCheck,
    ConnectionsCreated,
    ConnectionSetup,
    FailedInstance,
    ToolError,
    UnbindResult,
)
from interloper_toolkit.sources import normalized_asset_keys, unresolved_requirements

logger = logging.getLogger(__name__)

#: Upper bound on a live connection check: a tool must never hang on a dead host.
_CHECK_TIMEOUT = 15.0


def list_components(
    ctx: ToolkitContext, kind: str | None = None, q: str | None = None, limit: int = 50, offset: int = 0
) -> ComponentCounts | ComponentList | ToolError:
    """List the components in the organisation's collection, oldest first.

    This answers "what do we have?" — what *could* be added (the catalog of
    definitions) is the Catalog specialist's domain. Sensitive kinds
    (connections, configs, resources) always return identity and metadata
    only — never credential or config values.

    Args:
        kind: Component kind to list — e.g. 'source', 'connection',
            'destination', 'asset'. Omit for per-kind counts only; call again
            with a kind for the entries.
        q: Keep only components whose name or key contains this text,
            case-insensitively.
        limit: Maximum number of components to return (default 50).
        offset: Number of components to skip, for paging past the first page.

    Returns the page of components and the total number matching the filters.
    """
    try:
        if kind is None:
            counts: dict[str, int] = {}
            everything = ctx.store.components.list(ctx.org_id, ComponentQuery(q=q, roots_only=False, limit=None))
            for c in everything.items:
                counts[c.kind] = counts.get(c.kind, 0) + 1
            return ComponentCounts(
                component_counts=counts,
                message="Call again with a kind for the entries.",
            )
        if kind not in KINDS:
            return ToolError(error=f"Unknown kind '{kind}'", valid_values=sorted(KINDS.keys()))

        results = []
        components = ctx.store.components.list(
            ctx.org_id, ComponentQuery(kind=[kind], q=q, roots_only=False, limit=limit, offset=offset)
        )
        for c in components.items:
            entry = ComponentSummary(
                id=str(c.id),
                key=c.key,
                name=c.name,
                type_name=(ctx.catalog.get(c.key) or {}).get("name", c.key),
                created_at=c.created_at,
            )
            # Fail closed: a sensitive kind's config is (or wraps) credentials.
            if not KINDS[kind].sensitive:
                entry.config = c.config
            if kind == "source":
                entry.asset_count = len(c.children)
            results.append(entry)

        return ComponentList(kind=kind, count=len(results), total=components.total, components=results)
    except Exception as e:
        return ToolError(error=str(e))


@requires_role("editor")
def update_component(
    ctx: ToolkitContext,
    component_id: str,
    name: str | None = None,
    config_updates: dict[str, Any] | None = None,
    asset_keys: list[str] | None = None,
) -> ComponentUpdated | ToolError:
    """Edit an existing component in the organisation's collection.

    Works on any kind: rename it, change config values, or change which of a
    source's assets are enabled. Recap exactly what changes (old → new) and
    get the user's explicit confirmation BEFORE calling this.

    Config updates are partial — only the fields passed change, the rest of
    the stored config is kept; pass null to reset a field to its default.
    Connection configs hold credentials and are never edited here: the user
    changes those in the app (renaming a connection is fine). Rebinding
    relations (a source's connection, a job's targets) is not config either:
    use bind_relation and unbind_relation.

    Args:
        component_id: UUID of the component, from list_components.
        name: New display name; omit to keep the current one.
        config_updates: Config fields to change, merged over the stored
            config — e.g. ``{"cron": "0 7 * * *"}`` on a job, or
            ``{"account_id": ...}`` on a source.
        asset_keys: Sources only — the child asset keys to enable, replacing
            the current selection exactly. Omit to leave it unchanged.
    """
    try:
        component = ctx.store.components.get(UUID(component_id), org_id=ctx.org_id)
        if name is None and config_updates is None and not asset_keys:
            return ToolError(error="Nothing to update — pass name, config_updates, or asset_keys")
        if config_updates and KINDS[component.kind].sensitive:
            return ToolError(
                error=(
                    f"The config of a {component.kind} holds credentials and cannot be edited in chat — "
                    "the user changes it in the app, or sets up a new one via the secure form. "
                    "Renaming is allowed."
                )
            )

        config = None
        if config_updates:
            # Sensitive kinds were refused above, so the plain config column
            # is the full stored payload.
            config = dict(component.config or {})
            for field, value in config_updates.items():
                if value is None:
                    config.pop(field, None)
                else:
                    config[field] = value

        children = None
        defn = ctx.catalog.get(component.key)
        if asset_keys:
            if component.kind != "source":
                return ToolError(error=f"Components of kind '{component.kind}' have no assets")
            if defn is None:
                return ToolError(
                    error=f"'{component.key}' is no longer in the catalog — its asset selection cannot change"
                )
            children, error = normalized_asset_keys(defn, component.key, asset_keys)
            if error:
                return error

        try:
            row = ctx.store.components.update(component.id, name=name, config=config, children=children)
        except (ConfigError, CatalogKeyError) as e:
            return ToolError(error=str(e))

        return ComponentUpdated(
            message=f"{component.kind.capitalize()} '{row.name or row.key}' updated",
            component=ComponentRef(id=row.id, kind=row.kind, key=row.key, name=row.name),
            asset_count=len(row.children) if children is not None else None,
            changed_fields=sorted(config_updates) if config_updates else None,
            unresolved_requirements=unresolved_requirements(defn, row) if children is not None and defn else None,
        )
    except Exception as e:
        return ToolError(error=str(e))


def get_delete_impact(ctx: ToolkitContext, component_ids: list[str]) -> ComponentDeleteImpact | ToolError:
    """Preview what deleting components would do, without deleting anything.

    Reports the components that would go, how many source-owned assets go
    with them, the components whose bindings block the deletion (they must be
    unbound or deleted first) and those that would merely lose a binding (a
    job's targets, a hook's watches). Pass every component of a planned
    removal together: bindings among them don't count, so the preview shows
    what the whole set leaves behind. Call this to build the recap before
    delete_component.

    Args:
        component_ids: UUIDs of the components to delete, from list_components.
    """
    if not component_ids:
        return ToolError(error="Pass at least one component id")
    try:
        components = [ctx.store.components.get(UUID(one), org_id=ctx.org_id) for one in component_ids]
        impact = ctx.store.components.delete_impact([c.id for c in components])
    except (NotFoundError, ValueError) as e:
        return ToolError(error=str(e))
    return ComponentDeleteImpact(
        components=[ComponentRef(id=c.id, kind=c.kind, key=c.key, name=c.name) for c in components],
        asset_count=sum(len(c.children) for c in components),
        blocking=[ComponentRef.model_validate(ref) for ref in impact.blocking],
        detaching=[ComponentRef.model_validate(ref) for ref in impact.detaching],
    )


@requires_role("editor")
def delete_component(ctx: ToolkitContext, component_id: str) -> ComponentDeleted | ToolError:
    """Delete a component from the organisation's collection, permanently.

    Works on any kind; a source's assets go with it. An asset a source owns
    is not deleted on its own: change the source's asset selection with
    update_component instead. A component bound to it under a consuming
    relation (a source's connection or destinations, a required upstream)
    refuses the deletion, and the error's ``used_by`` names those components:
    unbind or delete them first. Removing several components therefore goes
    referrers first: jobs and sources before the connections and destinations
    they use. Bindings that only scope something (a job's targets, a hook's
    watches) are dropped. Preview with get_delete_impact, recap what goes and
    what loses a binding, and get the user's explicit confirmation BEFORE
    calling this.

    Args:
        component_id: UUID of the component, from list_components.
    """
    try:
        component = ctx.store.components.get(UUID(component_id), org_id=ctx.org_id)
        ctx.store.components.delete(component.id)
    except InUseError as e:
        return ToolError(
            error=f"{e}. Unbind or delete those first.",
            used_by=[ComponentRef.model_validate(ref) for ref in e.referrers],
        )
    except (ConfigError, NotFoundError, ValueError) as e:
        return ToolError(error=str(e))
    return ComponentDeleted(
        message=f"{component.kind.capitalize()} '{component.name or component.key}' deleted",
        component=ComponentRef(id=component.id, kind=component.kind, key=component.key, name=component.name),
        asset_count=len(component.children) if component.kind == "source" else None,
    )


# -- Relations (write) ---------------------------------------------------------


@requires_role("editor")
def bind_relation(ctx: ToolkitContext, component_id: str, relation: str, to_id: str) -> BindResult | ToolError:
    """Bind one component to another under a relation its class declares.

    Works on any kind: a source's connection, a job's watched assets, a
    destination target, whatever relation the component's own class
    declares. A ``many`` relation accumulates; a single-valued one repoints, so
    rebinding it needs no prior unbind_relation call. An asset's upstream
    relation needs no binding: unbound, it is automatic and reads every matching
    asset of the organisation, accounts added later included; binding it narrows it to
    exactly what is bound. A source or asset declaring ``upstream`` narrows
    its upstream relations to sources instead: bind ``upstream`` to each
    source to read, an asset's own upstream sources replace its source's, and
    a relation none of whose sources is bound there reads nothing. Recap what the binding changes and
    get the user's explicit confirmation BEFORE calling this.

    Args:
        component_id: UUID of the component the row goes from.
        relation: The relation, which the component's class must declare.
        to_id: UUID of the component the row points at. Must belong to the
            same organisation.
    """
    try:
        src = ctx.store.components.get(UUID(component_id), org_id=ctx.org_id)
        row = ctx.store.relations.add(src.id, relation=relation, to_id=UUID(to_id))
    except (ConfigError, NotFoundError, ValueError) as e:
        return ToolError(error=str(e))
    return BindResult(from_id=str(row.from_id), relation=row.relation, to_id=str(row.to_id), to_kind=row.to_kind)


@requires_role("editor")
def unbind_relation(ctx: ToolkitContext, component_id: str, relation: str, to_id: str) -> UnbindResult | ToolError:
    """Detach one component from another under one of its relations.

    A non-optional relation cannot be emptied, only repointed with
    bind_relation, except an asset's upstream relation: removing its last
    binding makes it automatic again, reading every matching asset of the organisation.
    Recap what the component loses and get the user's explicit confirmation
    BEFORE calling this.

    Args:
        component_id: UUID of the component the row goes from.
        relation: The relation the row belongs to.
        to_id: UUID of the component the removed row points at. Removing a
            row that isn't there is a no-op.
    """
    try:
        src = ctx.store.components.get(UUID(component_id), org_id=ctx.org_id)
        ctx.store.relations.delete(src.id, relation=relation, to_id=UUID(to_id))
    except (ConfigError, NotFoundError, ValueError) as e:
        return ToolError(error=str(e))
    return UnbindResult(from_id=component_id, relation=relation, to_id=to_id)


# -- Connections (kind-specific by nature) ---------------------------------------


def connection_definition(ctx: ToolkitContext, connection_key: str) -> dict[str, Any] | ToolError:
    """The catalog's connection definition under a key.

    Not a tool: the surfaces' connection setup tools share it to refuse an
    unknown key the same way.

    Args:
        ctx: The toolkit context.
        connection_key: Catalog key of the connection definition.

    Returns:
        The definition, or an error listing the valid connection keys.
    """
    defn = ctx.catalog.get(connection_key)
    if defn is None or defn.get("kind") != "connection":
        return ToolError(
            error=f"Connection definition '{connection_key}' not found in catalog",
            valid_values=sorted(k for k, d in ctx.catalog.items() if d.get("kind") == "connection"),
        )
    return defn


def request_connection_setup(
    ctx: ToolkitContext, connection_key: str, name: str | None = None
) -> ConnectionSetup | ToolError:
    """Hand the user a link to the app's secure connection setup form.

    Call this to let the user create a connection: the form for the given
    definition (OAuth sign-in when available, manual credential entry
    otherwise) sends the credentials directly to the API. Never ask the user
    to share credentials in the chat instead. Give the user ``setup_url`` to
    open it, ask them to say when they are done, then verify with
    check_connection using the returned ``connection_id``, the id the form
    creates the connection under. A null ``setup_url`` (and so a null
    ``connection_id``) means this deployment has no public app URL: the user
    sets the connection up in the app themselves; find it with
    list_components, then verify it with check_connection.

    The response notes whether the user can sign in with the provider
    (``oauth_available``) or must enter credentials manually; an unknown key
    fails with the list of valid connection keys.

    Args:
        connection_key: Catalog key of the connection definition — usually
            ``<source_key>_connection`` (e.g. 'facebook_ads_connection').
        name: Optional display name to prefill in the form.
    """
    try:
        defn = connection_definition(ctx, connection_key)
        if isinstance(defn, ToolError):
            return defn
        oauth = (defn.get("config_schema") or {}).get("x-oauth")
        connection_id = uuid4()
        setup_url = _setup_url(ctx, connection_key, name, connection_id)
        return ConnectionSetup(
            message=(
                "Give the user setup_url; when they say they are done, verify with check_connection using "
                "connection_id."
                if setup_url
                else "This deployment has no public app URL: ask the user to set the connection up in the app, "
                "then find it with list_components and verify it with check_connection."
            ),
            connection_key=connection_key,
            name=name,
            oauth=oauth is not None,
            oauth_available=OAuthAppCredentials.is_configured(oauth["provider"]) if oauth else False,
            setup_url=setup_url,
            connection_id=connection_id if setup_url else None,
        )
    except Exception as e:
        return ToolError(error=str(e))


@requires_role("editor")
def create_connections(
    ctx: ToolkitContext, connection_key: str, instances: list[dict[str, Any]]
) -> ConnectionsCreated | ToolError:
    """Create connections from credential values already in the conversation.

    Use this when the values are already here: the user gave them, or another
    tool returned them (several read from a secret store, say). To get
    credentials from the user, call request_connection_setup, which opens the
    app's secure form; never ask the user to paste them. Recap and get explicit
    confirmation first, and never repeat a credential value back, not in the
    recap nor in your reply (identity and location only).

    Each config is validated against the connection definition and stored
    encrypted. Instances that fail are reported individually; the rest are
    created. Verify the results with check_connection afterwards.

    Args:
        connection_key: Catalog key of the connection definition
            (e.g. 'amazon_selling_partner_connection').
        instances: One entry per connection, each ``{"name": ...,
            "config": {<field>: <value>, ...}}`` — config carries the
            definition's fields (shared ones like client_id/client_secret
            repeated per instance, plus the per-instance secret).
    """
    try:
        defn = ctx.catalog.get(connection_key)
        if defn is None or defn.get("kind") != "connection":
            return ToolError(
                error=f"Connection definition '{connection_key}' not found in catalog",
                valid_values=sorted(k for k, d in ctx.catalog.items() if d.get("kind") == "connection"),
            )
        cleaned: list[tuple[str, dict[str, Any]]] = [
            (str(i["name"]), i["config"])
            for i in instances
            if isinstance(i, dict) and i.get("name") and isinstance(i.get("config"), dict)
        ]
        if not cleaned:
            return ToolError(error="instances must carry at least one {name, config} entry")

        created, failed = [], []
        for name, config in cleaned:
            try:
                row = ctx.store.components.create(
                    ctx.org_id, kind="connection", key=connection_key, name=name, config=config
                )
            except (ConfigError, CatalogKeyError) as e:
                # str(e) may name required fields but never echoes values.
                failed.append(FailedInstance(name=name, error=str(e)))
                continue
            created.append(ComponentRef(id=row.id, kind=row.kind, key=row.key, name=row.name))

        return ConnectionsCreated(
            message=f"{len(created)} connection(s) created" + (f", {len(failed)} failed" if failed else ""),
            created=created,
            failed=failed,
        )
    except InterloperError as e:
        return ToolError(error=str(e))
    except Exception as e:
        # A database error's text carries its statement's parameters, the credentials among them.
        return ToolError(error=f"Creating the connections failed ({type(e).__name__})")


async def check_connection(ctx: ToolkitContext, connection_id: str) -> ConnectionCheck | ToolError:
    """Run a health check on an existing connection.

    Loads the stored connection (which validates its config against the
    current catalog and environment) and, when the type supports it, makes a
    lightweight authenticated call to the provider to prove the credentials
    work. Use this to verify a connection after the user sets it up, or when
    data collection fails with authentication-looking errors.

    Args:
        connection_id: UUID of the connection, from list_components.

    Returns ``ok`` plus, on failure, a ``category`` ('config', 'auth',
    'network', 'error') and message. ``live`` is false when the type
    implements no check and only loading was verified.
    """
    try:
        component = ctx.store.components.get(UUID(connection_id), kind="connection", org_id=ctx.org_id)
        info = ComponentRef(id=component.id, kind=component.kind, key=component.key, name=component.name)
        try:
            (conn,) = ctx.store.collection(ctx.org_id).load(str(component.id))
        except ComponentLoadError as e:
            return ConnectionCheck(connection=info, ok=False, live=False, category="config", message=str(e))

        if not isinstance(conn, Connection):
            return ConnectionCheck(connection=info, ok=True, live=False)
        result = await conn.verify(timeout=_CHECK_TIMEOUT)
        return ConnectionCheck(connection=info, **result.model_dump())
    except Exception as e:
        return ToolError(error=str(e))


def _setup_url(ctx: ToolkitContext, connection_key: str, name: str | None, connection_id: UUID) -> str | None:
    """The app's connection form for a definition in the context's organisation, pre-filled with a name.

    Args:
        ctx: The call's context, whose organisation's key leads the path.
        connection_key: The connection definition to open the form for.
        name: The display name to prefill, or ``None``.
        connection_id: The id the form creates the connection under.

    Returns:
        The deep link, or ``None`` when the deployment has no public app URL.
    """
    base = ServerSettings.get().external_url.rstrip("/")
    if not base:
        return None
    organisation_key = ctx.store.organisations.get(ctx.org_id).key
    query = {"new": connection_key, **({"name": name} if name else {}), "id": str(connection_id)}
    return f"{base}/{organisation_key}/components/connections?{urlencode(query)}"
