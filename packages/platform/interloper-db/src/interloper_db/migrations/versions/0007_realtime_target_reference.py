"""Nest a run's or backfill's component in its realtime record, as a reference.

``notify_target_change`` sent the row with three fields read off its
component: ``component_kind``, ``component_key`` and ``component_name``. It
now sends the row with the component nested under ``component``, in the
reference's wire shape the API's responses nest (``id``, ``kind``, ``key``,
``source_key``, ``parent_id``, ``name``), read in one statement with the
owning source's key; ``null`` when the component is gone. The row's own
``component_id`` stays. The triggers name the function, so they are kept.

An app still on the previous release keeps the labels of the rows it listed
when one is updated over realtime, but a run inserted over realtime shows a
blank label and the asset icon until it reloads. The downgrade restores 0002's function.

Revision ID: 0007
Revises: 0006
"""

from __future__ import annotations

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | None = None
depends_on: str | None = None

_NESTED_TARGET = r"""CREATE OR REPLACE FUNCTION public.notify_target_change()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
    DECLARE
        target jsonb;
    BEGIN
        SELECT jsonb_build_object('id', c.id, 'kind', c.kind, 'key', c.key,
                                  'source_key', p.key, 'parent_id', c.parent_id, 'name', c.name)
        INTO target FROM components c LEFT JOIN components p ON p.id = c.parent_id
        WHERE c.id = NEW.component_id;
        PERFORM pg_notify('table_changes', jsonb_build_object(
            'table', TG_TABLE_NAME,
            'op', TG_OP,
            'org_id', NEW.org_id,
            'record', to_jsonb(NEW) || jsonb_build_object('component', target)
        )::text);
        RETURN NEW;
    END;
    $function$"""

_FLATTENED_TARGET = r"""CREATE OR REPLACE FUNCTION public.notify_target_change()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
    DECLARE
        target_kind text;
        target_key text;
        target_name text;
    BEGIN
        SELECT kind, key, name INTO target_kind, target_key, target_name
        FROM components WHERE id = NEW.component_id;
        PERFORM pg_notify('table_changes', jsonb_build_object(
            'table', TG_TABLE_NAME,
            'op', TG_OP,
            'org_id', NEW.org_id,
            'record', to_jsonb(NEW) || jsonb_build_object(
                'component_kind', target_kind,
                'component_key', target_key,
                'component_name', target_name
            )
        )::text);
        RETURN NEW;
    END;
    $function$"""


def upgrade() -> None:
    op.execute(_NESTED_TARGET)


def downgrade() -> None:
    op.execute(_FLATTENED_TARGET)
