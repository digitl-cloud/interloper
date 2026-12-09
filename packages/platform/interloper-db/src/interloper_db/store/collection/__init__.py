"""Collection: the components of one organisation, read from the database, and the refs naming them."""

from interloper_db.store.collection.base import Collection
from interloper_db.store.collection.ref import ComponentRef

__all__ = ["Collection", "ComponentRef"]
