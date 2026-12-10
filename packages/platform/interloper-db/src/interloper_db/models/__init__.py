"""SQLModel database models for interloper persistence.

The schema mirrors the framework's own model: everything is a Component,
persisted in a single ``components`` table, with typed relations in a single
``component_relations`` table. The catalog (Python class definitions) provides
the schema; the database stores instance data.

Key design decisions:
- One row per component instance; ``kind`` discriminates. New kinds need no
  schema changes.
- Three payload columns with distinct contracts: ``config`` (the spec — user
  intent, the Spec init payload), ``state`` (machine-owned runtime
  state, written only by operators via targeted updates, always safe to
  discard), and ``data`` (Fernet-encrypted secrets).
- Relations carry ``org_id``/``from_kind``/``to_kind`` denormalized but drift-proof:
  composite foreign keys onto ``UNIQUE (id, org_id, kind)`` force them to match
  the referenced rows, giving DB-level kind- and tenant-safety.
- Auth tables (profiles, organisations, tokens, OAuth clients and grants) live alongside data
  models so that ``create_all()`` provisions everything in one shot.
"""

from interloper_db.models.auth import Identity, Invitation, Organisation, Profile, Role, UserOrganisation
from interloper_db.models.columns import table_of
from interloper_db.models.components import Component, ComponentRelation
from interloper_db.models.conversations import Conversation
from interloper_db.models.dashboards import Dashboard
from interloper_db.models.oauth import AuthorizationCode, OAuthClient
from interloper_db.models.quotas import Quota, Usage
from interloper_db.models.runs import (
    ACTIVE_BACKFILL_STATUSES,
    OPEN_RUN_STATUSES,
    TERMINAL_RUN_STATUSES,
    Backfill,
    BackfillStatus,
    Event,
    Execution,
    Overdue,
    Partition,
    Run,
    RunStatus,
)
from interloper_db.models.tokens import Audience, Token, TokenKind

__all__ = [
    "ACTIVE_BACKFILL_STATUSES",
    "OPEN_RUN_STATUSES",
    "TERMINAL_RUN_STATUSES",
    "Audience",
    "AuthorizationCode",
    "Backfill",
    "BackfillStatus",
    "Component",
    "ComponentRelation",
    "Conversation",
    "Dashboard",
    "Event",
    "Execution",
    "Identity",
    "Invitation",
    "OAuthClient",
    "Organisation",
    "Overdue",
    "Partition",
    "Profile",
    "Quota",
    "Role",
    "Run",
    "RunStatus",
    "Token",
    "TokenKind",
    "Usage",
    "UserOrganisation",
    "table_of",
]
