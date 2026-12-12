"""Shared FastAPI dependencies: application state, identity, role gates, and the database session.

Five concerns, one import surface. ``state`` holds what ``create_app``
installs once at startup; ``auth`` resolves the caller and the organisation
the path names per request; ``rbac`` gates handlers on the caller's role there;
``collection`` hands a request one collection of the organisation's
components; ``database`` shares one database session among a read request's
store calls.

A dependency that does no I/O is ``async``, so FastAPI calls it on the event
loop: it hands a sync one to its threadpool, a thread hop every request pays.
Only the dependencies that read the database stay sync.
"""

from interloper_api.dependencies.auth import (
    CallerCredential,
    CallerCredentialDep,
    CurrentUserDep,
    OrgDep,
    OrgScope,
    PresentedCredential,
    SessionUserDep,
    get_caller,
    get_caller_credential,
    get_org_scope,
    get_session_caller,
    require_run,
    session_user,
)
from interloper_api.dependencies.collection import CollectionDep, get_collection
from interloper_api.dependencies.database import share_read_session
from interloper_api.dependencies.rbac import (
    AdminDep,
    EditorDep,
    SuperAdminDep,
    ViewerDep,
    load_authorized,
    require_admin,
    require_editor,
    require_super_admin,
    require_viewer,
)
from interloper_api.dependencies.state import (
    AgentDep,
    AuthorizationServerDep,
    CatalogDep,
    FeaturesDep,
    LoginDep,
    LoginProviderDep,
    OfferedLoginDep,
    SettingsDep,
    State,
    StateDep,
    StoreDep,
    get_agent,
    get_authorization_server,
    get_catalog,
    get_features,
    get_login,
    get_login_provider,
    get_offered_login,
    get_settings,
    get_state,
    get_store,
)

__all__ = [
    "AdminDep",
    "AgentDep",
    "AuthorizationServerDep",
    "CallerCredential",
    "CallerCredentialDep",
    "CatalogDep",
    "CollectionDep",
    "CurrentUserDep",
    "EditorDep",
    "FeaturesDep",
    "LoginDep",
    "LoginProviderDep",
    "OfferedLoginDep",
    "OrgDep",
    "OrgScope",
    "PresentedCredential",
    "SessionUserDep",
    "SettingsDep",
    "State",
    "StateDep",
    "StoreDep",
    "SuperAdminDep",
    "ViewerDep",
    "get_agent",
    "get_authorization_server",
    "get_caller",
    "get_caller_credential",
    "get_catalog",
    "get_collection",
    "get_features",
    "get_login",
    "get_login_provider",
    "get_offered_login",
    "get_org_scope",
    "get_session_caller",
    "get_settings",
    "get_state",
    "get_store",
    "load_authorized",
    "require_admin",
    "require_editor",
    "require_run",
    "require_super_admin",
    "require_viewer",
    "session_user",
    "share_read_session",
]
