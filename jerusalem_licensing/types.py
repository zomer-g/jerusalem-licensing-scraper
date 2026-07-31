"""The two result shapes the scraper returns.

Deliberately plain dataclasses over plain dicts and strings: the whole point of
this package is that a caller can take a result apart without knowing anything
about the system it was extracted from. ``as_dict`` on each is the JSON form,
which is what the HTTP-facing documentation in docs/API.md describes.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class FileAttachment:
    """One document belonging to one file (תיק).

    ``item_index`` is the index of the ROW this document belongs to — not this
    attachment's position in the list. A file owns zero, one or dozens of
    documents, so the two are different numbers, and a consumer joining a row
    to its scans needs the row.

    ``local_path`` is None until something downloads the bytes: this package
    collects links, and downloading is the caller's decision (see
    ``download_session``).
    """

    original_filename: str
    source_url: str
    item_index: int = 0
    local_path: str | None = None
    size_bytes: int = 0
    mime_type: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "original_filename": self.original_filename,
            "source_url": self.source_url,
            "item_index": self.item_index,
            "local_path": self.local_path,
            "size_bytes": self.size_bytes,
            "mime_type": self.mime_type,
        }


@dataclass
class TabularResult:
    """What every scrape returns, whatever mode produced it.

    ``rows``        the records — one per תיק, or one per document for the
                    documents corpus. Every value is a string; see docs/API.md
                    on why nothing is coerced.
    ``fields``      ``[{"name", "type"}]`` in column order. Present even when
                    ``rows`` is empty, so a caller can always tell WHICH corpus
                    came back empty.
    ``attachments`` document links, only when ``download_files=True``.
    ``tables``      extra tables riding along with a single-file scrape (its
                    documents and each detail tab), ``[{"name","columns","rows"}]``.
    ``warning``     a human-readable note in Hebrew. A result with no rows and a
                    warning is the normal way this scraper says "nothing to
                    report" — it is not an exception, because for the "new"
                    mode that is the expected outcome most of the time.
    """

    rows: list[dict[str, str]] = field(default_factory=list)
    fields: list[dict[str, str]] = field(default_factory=list)
    attachments: list[FileAttachment] = field(default_factory=list)
    tables: list[dict[str, Any]] = field(default_factory=list)
    source_url: str = ""
    collector_name: str = ""
    warning: str | None = None
    stats: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "rows": self.rows,
            "fields": self.fields,
            "attachments": [a.as_dict() for a in self.attachments],
            "tables": self.tables,
            "source_url": self.source_url,
            "collector_name": self.collector_name,
            "warning": self.warning,
            "stats": self.stats,
        }
