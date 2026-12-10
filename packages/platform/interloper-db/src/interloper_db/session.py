"""How the store scopes its work to a session, and who owns the commit."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Engine, func, select
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlmodel import Session

#: The session an enclosing ``Store.transaction`` owns, if any. Store methods
#: join it instead of opening their own, so a caller can make several calls
#: atomic. Context-local, so concurrent requests never share one.
_open_transaction: ContextVar[Session | None] = ContextVar("interloper_db_transaction", default=None)

#: The session currently in scope, and how many nested scopes are sharing it.
#: One store method calling another must join rather than open a second
#: session, and only the outermost scope may commit. A ``shared_session``
#: binds one at depth 0, outside every store method.
_open_session: ContextVar[Session | None] = ContextVar("interloper_db_session", default=None)
_scope_depth: ContextVar[int] = ContextVar("interloper_db_scope_depth", default=0)


def commit(session: Session) -> None:
    """End a store method's unit of work.

    Commits when the method owns its unit of work (its own session, or the
    outermost call in a :func:`shared_session`), and flushes when something
    outside it does — an enclosing ``Store.transaction``, or an outer store
    method that this one was called from. The writes stay visible to the rest
    of that scope without being made durable early.

    Args:
        session: The session the calling method is working in.
    """
    if _open_transaction.get() is not None or _scope_depth.get() > 1:
        session.flush()
    else:
        session.commit()


def save(session: Session, row: Any, *loads: str) -> None:
    """End a store method's write: add the row, commit, and read it back whole.

    The row comes back refreshed, so server defaults (its id, its creation
    time) are set, and with every relationship in *loads* loaded, so a
    reader reaching it detached finds what it needs.

    Args:
        session: The session the calling method is working in.
        row: The row to persist.
        *loads: Relationship names to load before the session closes. A
            dotted path (``"target.parent"``) loads each step from the one
            before, one attribute at a time, and stops at the first ``None``.
    """
    session.add(row)
    commit(session)
    session.refresh(row)
    for path in loads:
        loaded: Any = row
        for name in path.split("."):
            loaded = getattr(loaded, name)
            if loaded is None:
                break


@contextmanager
def transaction(engine: Engine) -> Generator[Session, None, None]:
    """Run several store calls as one atomic unit of work.

    Store methods normally own a session each, which makes them individually
    atomic but never atomic *together*. Inside this block they all join one
    session and one commit::

        with store.transaction():
            source = store.components.create(...)
            store.relations.add(source.id, relation="destination", to_id=...)

    Nesting is a no-op: an inner block joins the outer one, so the outermost
    block alone decides commit or rollback.

    Args:
        engine: The engine to open the transaction on.

    Yields:
        The session backing the transaction.
    """
    joined = _open_transaction.get()
    if joined is not None:
        yield joined
        return

    session = Session(engine, expire_on_commit=False)
    transaction_token = _open_transaction.set(session)
    open_token = _open_session.set(session)
    depth = _scope_depth.set(1)
    try:
        with session:
            yield session
            session.commit()
    except BaseException:
        session.rollback()
        raise
    finally:
        _scope_depth.reset(depth)
        _open_session.reset(open_token)
        _open_transaction.reset(transaction_token)


@contextmanager
def shared_session(engine: Engine) -> Generator[Session, None, None]:
    """Let the store calls made in the block share one session, each still its own unit of work.

    A store method that opens its own session pays a connection checkout, a
    ``BEGIN`` and a ``ROLLBACK`` around its reads. Inside this block the
    methods join one session instead, and so share its connection and, until
    one of them commits, its transaction. Each still owns what it does as if
    it had opened the session: its writes commit when it ends, a failure
    rolls the open transaction back, and the rows it returns leave the
    session detached, so nothing a caller does to them reaches a later commit.

    The session connects on first use. Closing it ends the open transaction,
    a round trip, so an async caller closes it itself, off its event loop,
    before the block ends; the block's own close then has nothing left to do.

    Args:
        engine: The engine to open the session on.

    Yields:
        The session the store calls share.
    """
    session = Session(engine, expire_on_commit=False)
    open_token = _open_session.set(session)
    depth = _scope_depth.set(0)
    try:
        with session:
            yield session
    finally:
        _scope_depth.reset(depth)
        _open_session.reset(open_token)


@contextmanager
def session_scope(engine: Engine) -> Generator[Session, None, None]:
    """Work in a session on *engine*.

    Joins the session already in scope (an enclosing :func:`transaction`, a
    :func:`shared_session`, or an outer store method that called this one),
    so nested store calls share one session. Opens its own only when nothing
    is in scope.

    The outermost store method in a shared session ends its unit of work as
    if it had opened the session: a failure rolls back the open transaction,
    and the rows it loaded leave the session.

    Args:
        engine: The engine to open a session on when not already in one.

    Yields:
        The session to work in.
    """
    joined = _open_session.get()
    if joined is not None:
        outermost = _scope_depth.get() == 0
        depth = _scope_depth.set(_scope_depth.get() + 1)
        try:
            yield joined
        except BaseException:
            if outermost:
                joined.rollback()
            raise
        finally:
            _scope_depth.reset(depth)
            if outermost:
                joined.expunge_all()
        return

    session = Session(engine, expire_on_commit=False)
    open_token = _open_session.set(session)
    depth = _scope_depth.set(1)
    try:
        with session:
            yield session
    finally:
        _scope_depth.reset(depth)
        _open_session.reset(open_token)


def dialect_insert(session: Session) -> Any:
    """The upsert-capable ``INSERT`` constructor for a session's dialect.

    ``on_conflict_do_update`` is dialect-specific, so every upsert in the store
    goes through this rather than the generic ``insert``.

    Args:
        session: The session whose bind decides the dialect.

    Returns:
        The postgresql insert constructor, or the sqlite one for every other
        dialect (the tests run on in-memory SQLite).
    """
    return postgresql_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert


def database_now(session: Session) -> datetime:
    """The database server's current time, as an aware UTC datetime.

    Processes on different hosts (the scheduler, every run's pod) write and
    compare instants, so whatever must agree across them reads this clock
    rather than its own.

    Args:
        session: The session whose server is asked.

    Returns:
        The server time, always tz-aware (UTC is assumed when the dialect
        returns a naive value).
    """
    value = session.scalar(select(func.current_timestamp()))
    assert value is not None
    return value if value.tzinfo else value.replace(tzinfo=UTC)
