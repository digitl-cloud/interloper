"""ComponentStatus: whether a stored component is usable in this deployment."""

from __future__ import annotations

from enum import StrEnum

from interloper.catalog import Catalog


class ComponentStatus(StrEnum):
    """Usability state of a persisted component in this deployment."""

    OK = "ok"
    """Key resolves in the enabled catalog: the component is live."""

    DISABLED = "disabled"
    """Key exists in code but is not exposed by this deployment's catalog."""

    MISSING = "missing"
    """Key no longer exists in code at all: this is drift."""

    UNREADABLE = "unreadable"
    """Key resolves, but the stored payload does not decrypt: the active
    ``encryption.key`` was rotated or mismatches, or encryption is off. The row is
    intact; its config has to be re-entered or re-keyed."""

    @classmethod
    def of_key(cls, key: str, catalog: Catalog) -> ComponentStatus:
        """Whether a qualified key resolves in a catalog, exists only in the installed code, or is gone.

        An owned asset resolves by its qualified key, so a drifted source
        cascades to its assets, and an asset its source no longer declares
        reads as drifted under a live source.

        Args:
            key: The qualified key to resolve.
            catalog: The deployment's catalog.

        Returns:
            ``OK``, ``DISABLED`` or ``MISSING``.
        """
        if catalog.get(key) is not None:
            return cls.OK
        if Catalog.discover().get(key) is not None:
            return cls.DISABLED
        return cls.MISSING
