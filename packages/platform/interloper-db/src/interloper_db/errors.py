"""Errors the platform's persistence raises and its services map to responses.

Each still subclasses the framework's `InterloperError`, so one ``except
InterloperError`` catches them along with the framework's own.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID

from interloper.errors import ConfigError, InterloperError
from pydantic import ValidationError
from pydantic_core import ErrorDetails

if TYPE_CHECKING:
    from interloper_db.store.collection import ComponentRef


class NotFoundError(InterloperError, KeyError):
    """A database record was not found.

    Raised by the store layer; the API answers HTTP 404.
    """

    def __str__(self) -> str:
        """The message as raised, without the quotes ``KeyError`` adds.

        Returns:
            The first argument as text, or an empty string when there is none.
        """
        return str(self.args[0]) if self.args else ""


class ConflictError(InterloperError, ValueError):
    """A record's current state does not allow the requested operation.

    Raised by the store layer for a request that was well-formed but arrived
    at the wrong moment (a run already terminal, a stack whose latest attempt
    did not fail); the API answers HTTP 409.
    """


class InUseError(ConflictError):
    """A record cannot be deleted because other records still reference it.

    Raised by the store layer; the API answers HTTP 409 with the referrers.
    ``referrers`` carries the referencing records as the
    :class:`~interloper_db.store.collection.ComponentRef` their collection
    names them with, so callers can build structured error payloads.
    """

    def __init__(self, message: str, referrers: list[ComponentRef] | None = None) -> None:
        """Initialize with a user-facing message and the referencing records.

        Args:
            message: User-facing explanation of the conflict.
            referrers: The referencing records as refs; ``None`` is stored as an empty list.
        """
        super().__init__(message)
        self.referrers = referrers or []


class ComponentExistsError(ConflictError):
    """A component cannot be created under an id another component already holds.

    Raised by the store layer for a create that names its id, as a connection
    setup link does; the API answers HTTP 409 naming the id, so a caller that
    opened the same link twice can tell its connection already exists. The
    message names the id only, never the component holding it, whose
    organisation may not be the caller's.
    """

    def __init__(self, message: str, component_id: UUID) -> None:
        """Initialize with a user-facing message and the id that is taken.

        Args:
            message: User-facing explanation of the conflict.
            component_id: The id another component already holds.
        """
        super().__init__(message)
        self.component_id = component_id


class ReadOnlyError(ConflictError):
    """The collection is served from files, so the app cannot change it.

    Raised by the store layer for a change asked of a collection ``interloper
    dev`` serves from spec files or Python instances; the API answers HTTP
    409, naming the files.
    """


class QuotaExceededError(InterloperError):
    """An organisation quota does not allow the requested operation.

    Raised by the store layer; API routes surface it as HTTP 429 with the
    structured fields so clients can show limit and usage.
    """

    def __init__(self, message: str, *, quota: str, limit: int, used: int) -> None:
        """Initialize with a user-facing message and the quota context.

        Args:
            message: User-facing explanation of the refusal.
            quota: Name of the exceeded quota (e.g. ``"max_sources"``).
            limit: The quota's limit.
            used: Usage already counted against the limit.
        """
        super().__init__(message)
        self.quota = quota
        self.limit = limit
        self.used = used


class ComponentLoadError(InterloperError):
    """A stored component this deployment can no longer load.

    Its key no longer resolves in the catalog (the drift a component's
    status shows), its source no longer declares one of its assets, or its
    class refuses its stored config. The row is intact: a user repoints,
    re-keys or rewrites it, so the API answers it as a conflict rather than
    a failure. The message names the component and the fields at fault,
    never a value.
    """

    @classmethod
    def from_exception(
        cls, kind: str, qualified_key: str, component_id: UUID, error: ValidationError | ConfigError
    ) -> ComponentLoadError:
        """Name the component a load failed for, and why, without any value it holds.

        A pydantic ``ValidationError`` gives the model that refused (its
        ``title``), then each error's field location and kind (``missing``,
        ``int_parsing``), and its message only when a framework
        ``ConfigError`` raised it, since a validator's own message may quote
        the config it was given; a framework ``ConfigError`` gives its message.

        Args:
            kind: The component's kind.
            qualified_key: The component's qualified catalog key.
            component_id: The component's id.
            error: What core's `Spec` reader refused the stored rows with.

        Returns:
            The error, naming the component and the reason.
        """
        if isinstance(error, ValidationError):
            fields = "; ".join(
                cls._field_reason(detail) for detail in error.errors(include_url=False, include_input=False)
            )
            reason = f"{error.title}: {fields}"
        else:
            reason = f"{type(error).__name__}: {error}"
        return cls(f"{kind.capitalize()} '{qualified_key}' ({component_id}) can no longer be loaded: {reason}")

    @staticmethod
    def _field_reason(detail: ErrorDetails) -> str:
        """Name one validation error's field and its kind, with the message of the framework error that raised it.

        Args:
            detail: One entry of ``ValidationError.errors()``, read without its input.

        Returns:
            The field's dotted location (``(root)`` for the model itself) and
            the error's kind in parentheses, then the ``ConfigError`` message
            when one raised the error.
        """
        location = ".".join(str(part) for part in detail["loc"]) or "(root)"
        named = f"{location} ({detail['type']})"
        cause = detail.get("ctx", {}).get("error")
        return f"{named}: {cause}" if isinstance(cause, ConfigError) else named


class DecryptionError(InterloperError):
    """A stored payload this deployment cannot decrypt.

    The row is encrypted while encryption is off, or under another key than
    the configured one: the row's status is ``unreadable``. The row is
    intact: re-entering its config or re-keying it fixes it, so the API
    answers it as a conflict rather than a failure.
    """


class SQLiteRevisionError(InterloperError):
    """A SQLite database is at another migration revision than this release's head.

    SQLite databases are never migrated, so such a file can only be deleted,
    with its ``-wal`` and ``-shm`` files, and made anew. Raised by
    `SQLiteSchema`; what owns the file decides whether to.

    Attributes:
        path: The database file.
        revision: The revision the file is stamped at.
        head: The revision this release needs.
    """

    def __init__(self, path: Path, revision: str, head: str) -> None:
        """Initialize with the file and both revisions, the message saying how to start afresh.

        Args:
            path: The database file.
            revision: The revision the file is stamped at.
            head: The revision this release needs.
        """
        super().__init__(
            f"the SQLite database {path} is at revision {revision}, and this release needs {head}. SQLite databases "
            "are never migrated: delete it, with its -wal and -shm files, to start afresh."
        )
        self.path = path
        self.revision = revision
        self.head = head
