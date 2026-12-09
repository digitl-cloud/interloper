"""File formats for object-store destinations: records to bytes and back, one class per format.

Formats are declared under the ``formats`` section of an extension manifest,
each under its own key; core declares JSONL and CSV.
"""

from __future__ import annotations

import csv
import inspect
import io
import json
from abc import ABC, abstractmethod
from typing import Any, ClassVar

from interloper.registry import Registry
from interloper.schema import FieldSpec
from interloper.utils.json import json_default, replace_non_finite


class FileFormat(ABC):
    """Serialization strategy for one file format.

    ``serialize`` receives records (and the effective field specs, when a
    schema is known) and returns the object payload; ``deserialize`` parses a
    payload back into records.  Type restoration from text formats is the
    caller's concern (``Schema.reconcile``); formats only deal in bytes.
    """

    key: ClassVar[str]
    label: ClassVar[str]
    extension: ClassVar[str]
    content_type: ClassVar[str]

    @abstractmethod
    def serialize(self, rows: list[dict[str, Any]], specs: list[FieldSpec] | None) -> bytes:
        """Serialize records into the format's byte payload.

        Args:
            rows: The records to serialize.
            specs: The field specs, when the format uses a declared schema.

        Returns:
            The encoded payload.

        """

    @abstractmethod
    def deserialize(self, payload: bytes) -> list[dict[str, Any]]:
        """Parse a byte payload back into records.

        Args:
            payload: The encoded payload.

        Returns:
            One dict per record.

        """


class JSONLFormat(FileFormat):
    """Newline-delimited JSON, the load format BigQuery and most lakes expect."""

    key = "jsonl"
    label = "JSONL"
    extension = "jsonl"
    content_type = "application/jsonl"

    def serialize(self, rows: list[dict[str, Any]], specs: list[FieldSpec] | None) -> bytes:
        """Serialize records as one JSON object per line.

        Non-finite floats become ``null`` (invalid JSON otherwise); dates and
        decimals serialize via `json_default`.

        Args:
            rows: The records to serialize.
            specs: Accepted for the interface and unused by NDJSON.

        Returns:
            The NDJSON payload.
        """
        lines = (json.dumps(replace_non_finite(row), default=json_default) for row in rows)
        return "\n".join(lines).encode()

    def deserialize(self, payload: bytes) -> list[dict[str, Any]]:
        """Parse NDJSON lines into records.

        Args:
            payload: The NDJSON payload.

        Returns:
            One dict per non-empty line.
        """
        return [json.loads(line) for line in payload.decode().splitlines() if line.strip()]


class CSVFormat(FileFormat):
    """CSV with a header row; every value is stored as a string."""

    key = "csv"
    label = "CSV"
    extension = "csv"
    content_type = "text/csv"

    def serialize(self, rows: list[dict[str, Any]], specs: list[FieldSpec] | None) -> bytes:
        """Serialize records as CSV (the first row's keys are the headers).

        Args:
            rows: The records to serialize.
            specs: Accepted for the interface and unused by CSV.

        Returns:
            The CSV payload; empty for no rows.
        """
        if not rows:
            return b""
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
        return buffer.getvalue().encode()

    def deserialize(self, payload: bytes) -> list[dict[str, Any]]:
        """Parse CSV into records, reading empty cells as ``None``.

        Args:
            payload: The CSV payload.

        Returns:
            One dict per data row.
        """
        reader = csv.DictReader(io.StringIO(payload.decode()))
        return [{key: (None if value == "" else value) for key, value in row.items()} for row in reader]


def _adopt_format(name: str, loaded: Any) -> tuple[str, type[FileFormat]]:
    """Check a loaded ``formats`` entry is a FileFormat class setting every class attribute a format sets.

    Every object-store destination's config schema reads each installed
    format's label, so one incomplete format would fail the whole catalog;
    refused here, it is skipped and recorded like any entry that fails to load.

    Args:
        name: The entry's name, the format's key in the registry.
        loaded: The loaded object, expected to be a ``FileFormat`` class.

    Returns:
        The pair the registry stores: the declared name and the class.

    Raises:
        TypeError: If the entry is not a ``FileFormat`` class, or leaves a
            class attribute unset.
    """
    if not (isinstance(loaded, type) and issubclass(loaded, FileFormat)):
        raise TypeError(f"Entry '{name}' in the 'formats' section is not a FileFormat class: {loaded!r}")
    missing = [attribute for attribute in inspect.get_annotations(FileFormat) if not hasattr(loaded, attribute)]
    if missing:
        raise TypeError(f"Format '{name}' ({loaded.__qualname__}) does not set {', '.join(missing)}")
    return name, loaded


FORMATS: Registry[type[FileFormat]] = Registry("formats", adopt=_adopt_format)
