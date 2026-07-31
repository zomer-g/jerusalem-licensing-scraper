"""סקרייפר תיקי רישוי ובנייה — עיריית ירושלים.

A scraper for the Jerusalem municipality's public building-licensing register
(ykpubdata.jerusalem.muni.il). See README.md for the story and docs/API.md for
the full contract.

The whole public surface is one function::

    from jerusalem_licensing import scrape

    result = scrape(corpus="all", run_mode="item", run_item="2026/0100.00")
    result.rows        # [{"מספר תיק": "2026/0100.00", "סטטוס": …, …}]
    result.fields      # [{"name": "מספר תיק", "type": "text"}, …]
    result.warning     # a Hebrew note, or None

``scrape`` never raises for an empty result: a run that finds nothing comes back
with ``rows == []`` and a ``warning`` explaining why. For the "new" mode that is
the expected outcome most of the time, so it is not an error condition — see
docs/API.md#empty-results.
"""
from .engine import (  # noqa: F401
    AXES,
    COLUMNS,
    DOCUMENT_COLUMNS,
    DOCUMENT_TABLE,
    SAMPLE_COLUMN,
    SITE,
    SYSTEM_CODE_RISHUI,
    TAB_PROCS,
    documents_url,
    is_ykpubdata_url,
    make_download_session,
    parse_ykpubdata_url,
    sample_stamp,
    scrape_ykpubdata as scrape,
    tik_url,
)
from .types import FileAttachment, TabularResult  # noqa: F401

__version__ = "1.0.0"

__all__ = [
    "scrape",
    "TabularResult",
    "FileAttachment",
    "COLUMNS",
    "DOCUMENT_COLUMNS",
    "DOCUMENT_TABLE",
    "SAMPLE_COLUMN",
    "TAB_PROCS",
    "AXES",
    "SITE",
    "SYSTEM_CODE_RISHUI",
    "is_ykpubdata_url",
    "parse_ykpubdata_url",
    "tik_url",
    "documents_url",
    "sample_stamp",
    "make_download_session",
    "__version__",
]
