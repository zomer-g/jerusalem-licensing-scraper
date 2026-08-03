"""Pure (no network) tests for the ykpubdata engine.

The fixtures are trimmed copies of real gateway responses captured from
ykpubdata.jerusalem.muni.il on 2026-07-31. What these guard:

* the two-table shape — the register is exactly ONE row per תיק, and the
  documents are their own table joined back on מספר תיק;
* attachment ``item_index`` pointing at the FILE's row, for files that own
  zero, one or several documents (lessons #12);
* discovery merging several search axes without double-counting a file, and
  stopping early when the run is capped;
* an empty/failed sweep producing a warning instead of an empty version.
"""
from __future__ import annotations

import os
import sys

import pytest

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from ykpubdata import engine as _engine  # noqa: E402
from ykpubdata.engine import (  # noqa: E402
    DOCUMENT_COLUMNS, DOCUMENT_TABLE, PROC_ARCHIV, PROC_GUSHIM, PROC_HEITER,
    PROC_HELKOT, PROC_SEARCH, PROC_STREETS, PROC_TABAS, SYSTEM_CODE_RISHUI,
    _attachments, _clean_helka, _document_rows, _documents, _extra_tables,
    _row_for_tik, discover_tikim, scrape_ykpubdata,
)

SYS = SYSTEM_CODE_RISHUI

SEARCH_HIT = {
    "ID": 58350,
    "tik_num": "1992/0699.03",
    "status_code": 28000042,
    "teurStatus": "הוכנה טיוטת היתר בניה",
    "taarih_status": "1995-11-15T00:00:00",
    "sugbakasha_code": 25000006,
    "teurSugbakasha": "שינויים בבנין קיים",
    "mahut_bakasha": "תוכנית שינווים",
}

TEUR = {
    "tikNum": "1992/0699.03",
    "teurShimusCodehMulti": "מגורים",
    "shetahAtar": 838.0,
    "teurMakom": "ווגווד 3 ירושלים",
    "misparBait": "3",
    "shemRehov": "יאשיה ודגווד",
    "shemSchuna": "מושבה גרמנית",
    "baaleiInyanList": [
        {"prati": "גבריאל", "mishpaha": "מנגד", "teurSugBaalInyan": "בעל הנכס/חוכר"},
        {"prati": "נחום", "mishpaha": "מלצר", "teurSugBaalInyan": "עורך בקשה"},
    ],
}

DOC_A = {
    "tikNum": "1992/0699.03", "docExtension": "", "documentDescr": "עדכון סטאטוס סריקה",
    "dateIn": "13/03/2022",
    "urlDoc": "https://jerarchivews.jerusalem.muni.il/api/items/AAAA",
}
DOC_B = dict(DOC_A, documentDescr="גרמושקה", docExtension="pdf",
             urlDoc="https://jerarchivews.jerusalem.muni.il/api/items/BBBB")


class FakeClient:
    """Stands in for ``_engine._Client``: same three entry points, canned rows.

    ``responses`` maps a proc number to either a list of rows or a callable
    taking the request params, so a test can vary a proc's answer per file.
    """

    def __init__(self, responses=None):
        self.responses = responses or {}
        self.calls: list[tuple[int, dict]] = []
        self.bans = 0
        self.concurrency = 1

    def call(self, proc, params):
        self.calls.append((proc, params))
        answer = self.responses.get(proc, [])
        return list(answer(params) if callable(answer) else answer)

    def search(self, system_code, **axis):
        params = {"systemId": system_code, **axis}
        return self.call(PROC_SEARCH, params)

    def map(self, fn, items):
        return [fn(item) for item in items]

    def imap(self, fn, items):
        """Same contract as the real one: (item, result) as each completes.
        Sequential here, so tests stay deterministic."""
        for item in items:
            yield item, fn(item)

    def close(self):
        pass


# --------------------------------------------------------------------------
# Rows
# --------------------------------------------------------------------------

def test_a_file_with_no_documents_is_still_one_row():
    row = _row_for_tik("1992/0699.03", {"_search": SEARCH_HIT, "_extra": {}},
                       {"documents": [], "tabs": {}}, SYS)
    assert row["מספר מסמכים"] == "0"
    assert row["סטטוס"] == "הוכנה טיוטת היתר בניה"
    assert row["קישור לתיק"].endswith("TikNum=1992/0699.03&SystemCode=26400046"
                                      "&Page=BakashalInfo")
    # The links are a table of their own — the register never carries them.
    assert not any("קישור" in c and "תיק" not in c for c in row)


def test_the_register_row_only_counts_documents():
    enriched = {"documents": [
        {"שם מסמך": "גרמושקה", "תאריך מסמך": "13/03/2022", "סוג קובץ": "pdf",
         "קישור למסמך": "https://jerarchivews.jerusalem.muni.il/api/items/BBBB"},
        {"שם מסמך": "היתר, מתוקן", "תאריך מסמך": "01/01/2020", "סוג קובץ": "",
         "קישור למסמך": "https://jerarchivews.jerusalem.muni.il/api/items/CCCC"},
    ], "tabs": {}}
    row = _row_for_tik("1992/0699.03", {"_search": SEARCH_HIT, "_extra": {}},
                       enriched, SYS)
    assert row["מספר מסמכים"] == "2"
    assert "קישורי מסמכים" not in row


def test_documents_become_their_own_joinable_table():
    """One row per document, carrying the keys that join it to its file."""
    ordered = ["A/1.00", "B/2.00", "C/3.00"]
    files = {tik: {"_search": {"tik_num": tik, "ID": 100 + i}, "_extra": {}}
             for i, tik in enumerate(ordered)}
    per_tik = {
        "A/1.00": {"documents": [], "tabs": {}},
        "B/2.00": {"documents": [
            {"שם מסמך": "גרמושקה", "תאריך מסמך": "13/03/2022", "סוג קובץ": "pdf",
             "קישור למסמך": "https://jerarchivews.jerusalem.muni.il/api/items/BBBB"},
        ], "tabs": {}},
        "C/3.00": {"documents": [
            {"שם מסמך": "טופס 1", "תאריך מסמך": "01/01/2020", "סוג קובץ": "",
             "קישור למסמך": "https://jerarchivews.jerusalem.muni.il/api/items/C1"},
            {"שם מסמך": "נסח טאבו", "תאריך מסמך": "02/01/2020", "סוג קובץ": "",
             "קישור למסמך": "https://jerarchivews.jerusalem.muni.il/api/items/C2"},
        ], "tabs": {}},
    }
    rows = _document_rows(ordered, files, per_tik)
    assert [r["מספר תיק"] for r in rows] == ["B/2.00", "C/3.00", "C/3.00"]
    # A file with no documents contributes none — it is not a null row.
    assert "A/1.00" not in [r["מספר תיק"] for r in rows]
    # The ordinal restarts per file, so (מספר תיק, מספר מסמך) is unique.
    assert [r["מספר מסמך"] for r in rows] == ["1", "1", "2"]
    assert rows[0]["מזהה פנימי"] == "101" and rows[1]["מזהה פנימי"] == "102"
    assert rows[2]["שם מסמך"] == "נסח טאבו"
    assert set(rows[0]) == set(DOCUMENT_COLUMNS)


def test_tab_data_fills_the_file_columns():
    row = _row_for_tik(
        "1992/0699.03", {"_search": SEARCH_HIT, "_extra": {}},
        {"documents": [], "tabs": {
            "teur": [TEUR],
            "gush_helka": [{"gush": 30011, "miHelka": 40, "adHelka": 40,
                            "shetahHelka": 838.0}],
        }}, SYS)
    assert row["שימוש"] == "מגורים"
    assert row["רחוב"] == "יאשיה ודגווד" and row["מספר בית"] == "3"
    assert row["שכונה"] == "מושבה גרמנית"
    assert row["גוש"] == "30011" and row["מחלקה"] == "40"
    assert row["בעלי עניין"] == ("גבריאל מנגד (בעל הנכס/חוכר) | "
                                 "נחום מלצר (עורך בקשה)")


def test_discovery_provenance_is_not_overwritten_by_a_tab():
    """The street sweep already knows the street; a later tab must not blank
    it out, and must not silently disagree with it either."""
    row = _row_for_tik(
        "1992/0699.03",
        {"_search": SEARCH_HIT, "_extra": {"אופן איתור": "רחוב", "רחוב": "המלאכה"}},
        {"documents": [], "tabs": {}}, SYS)
    assert row["רחוב"] == "המלאכה"
    assert row["אופן איתור"] == "רחוב"


# --------------------------------------------------------------------------
# Attachments
# --------------------------------------------------------------------------

def _doc(tik, i):
    return {"שם מסמך": f"doc{i}", "תאריך מסמך": "", "סוג קובץ": "",
            "קישור למסמך":
                f"https://jerarchivews.jerusalem.muni.il/api/items/{tik}{i}"}


def test_attachment_item_index_points_at_its_files_row():
    """A row owns zero, one or several documents, so the index can't come from
    the attachment's position in the list — it must be the row (lessons #12)."""
    ordered = ["A/1.00", "B/2.00", "C/3.00"]
    per_tik = {tik: {"documents": [_doc(tik, i) for i in range(count)], "tabs": {}}
               for tik, count in zip(ordered, (0, 1, 3))}
    rows = [_row_for_tik(tik, {"_search": {"tik_num": tik}, "_extra": {}},
                         per_tik[tik], SYS) for tik in ordered]

    attachments = _attachments(ordered, per_tik)
    assert len(attachments) == 4          # 0 + 1 + 3
    assert [a.item_index for a in attachments] == [1, 2, 2, 2]
    for attachment in attachments:
        # The index addresses the register row, and that row is the file the
        # document's URL belongs to.
        assert attachment.source_url.startswith(
            "https://jerarchivews.jerusalem.muni.il/api/items/"
            + rows[attachment.item_index]["מספר תיק"])


def test_attachment_filenames_carry_the_extension_when_the_api_gives_one():
    per_tik = {"1992/0699.03": {"documents": [
        {"שם מסמך": "גרמושקה", "תאריך מסמך": "", "סוג קובץ": "pdf",
         "קישור למסמך": "https://jerarchivews.jerusalem.muni.il/api/items/BBBB"},
        {"שם מסמך": "סריקה", "תאריך מסמך": "", "סוג קובץ": "",
         "קישור למסמך": "https://jerarchivews.jerusalem.muni.il/api/items/CCCC"},
    ], "tabs": {}}}
    names = [a.original_filename
             for a in _attachments(["1992/0699.03"], per_tik)]
    assert names[0].endswith("גרמושקה.pdf")
    # docExtension is empty on most archive rows — the real type only shows up
    # in the response headers, so the name stays extensionless here.
    assert names[1].endswith("סריקה")
    assert all(name.startswith("1992-0699.03_") for name in names)


def test_no_attachments_are_built_for_a_file_without_documents():
    assert _attachments(["A/1.00"], {"A/1.00": {"documents": [], "tabs": {}}}) == []


# --------------------------------------------------------------------------
# Documents
# --------------------------------------------------------------------------

def test_only_the_archive_proc_is_called_by_default():
    """מסמכי היתר returned zero rows on all 90 files sampled live, so it is
    off — calling it would double the document cost of the whole register."""
    client = FakeClient({PROC_ARCHIV: [DOC_A], PROC_HEITER: [DOC_B]})
    docs = _documents(client, "1992/0699.03", SYS)
    assert [d["קישור למסמך"].rsplit("/", 1)[-1] for d in docs] == ["AAAA"]
    assert docs[0]["שם מסמך"] == "עדכון סטאטוס סריקה"
    assert docs[0]["תאריך מסמך"] == "13/03/2022"
    assert PROC_HEITER not in [proc for proc, _ in client.calls]


def test_permit_documents_merge_and_dedupe_on_the_url_when_enabled():
    client = FakeClient({PROC_ARCHIV: [DOC_A, DOC_B], PROC_HEITER: [DOC_B]})
    docs = _documents(client, "1992/0699.03", SYS, permit_documents=True)
    assert [d["קישור למסמך"].rsplit("/", 1)[-1] for d in docs] == ["AAAA", "BBBB"]
    assert docs[1]["סוג קובץ"] == "pdf"


def test_documents_skip_rows_with_no_url():
    client = FakeClient({PROC_ARCHIV: [dict(DOC_A, urlDoc=""), DOC_B]})
    assert len(_documents(client, "1992/0699.03", SYS)) == 1


# --------------------------------------------------------------------------
# Discovery
# --------------------------------------------------------------------------

def _discovery_client():
    streets = [{"Semel": "1", "StreetName": "המלאכה"},
               {"Semel": "2", "StreetName": "יפו"}]
    tabas = [{"mezahe": "2465"}]

    def search(params):
        if params.get("rehovCode") == "1":
            return [dict(SEARCH_HIT, tik_num="A/1.00")]
        if params.get("rehovCode") == "2":
            return [dict(SEARCH_HIT, tik_num="B/2.00")]
        if params.get("mezahe") == "2465":
            # Also reachable from a street — must not become a second file.
            return [dict(SEARCH_HIT, tik_num="A/1.00"),
                    dict(SEARCH_HIT, tik_num="C/3.00")]
        return []

    return FakeClient({PROC_STREETS: streets, PROC_TABAS: tabas,
                       PROC_SEARCH: search})


def test_axes_are_unioned_and_a_shared_file_is_kept_once():
    client = _discovery_client()
    files = discover_tikim(client, SYS, ["streets", "tabas"], lambda *a: None)
    assert sorted(files) == ["A/1.00", "B/2.00", "C/3.00"]
    # The cheap axis found A first, so it keeps the street provenance.
    assert files["A/1.00"]["_extra"]["אופן איתור"] == "רחוב"
    assert files["A/1.00"]["_extra"]["רחוב"] == "המלאכה"
    # …and the plan axis still contributes the column the street axis lacked.
    assert files["A/1.00"]["_extra"]['תב"ע'] == "2465"
    assert files["C/3.00"]["_extra"]["אופן איתור"] == 'תב"ע'


def test_discovery_stops_once_the_cap_is_reached(monkeypatch):
    """A capped run must not sweep the whole city and then throw it away."""
    monkeypatch.setattr(_engine, "_SWEEP_CHUNK", 1)
    client = _discovery_client()
    files = discover_tikim(client, SYS, ["streets", "tabas"], lambda *a: None,
                           limit=1)
    assert len(files) == 1
    # One streets lookup + exactly one search, and the plan axis never runs.
    assert [proc for proc, _ in client.calls] == [PROC_STREETS, PROC_SEARCH]


def test_unknown_axis_is_skipped_not_fatal():
    client = _discovery_client()
    files = discover_tikim(client, SYS, ["nope", "streets"], lambda *a: None)
    assert sorted(files) == ["A/1.00", "B/2.00"]


def test_clean_helka_undoes_the_shuma_offset():
    # The site's own dropdown subtracts 5000 before searching.
    assert _clean_helka(5040) == 40
    assert _clean_helka(40) == 40
    assert _clean_helka(None) is None
    assert _clean_helka("") is None


# --------------------------------------------------------------------------
# Extra tables
# --------------------------------------------------------------------------

def test_extra_tables_are_keyed_by_file_and_flatten_nested_values():
    tables = _extra_tables({"1992/0699.03": {"tabs": {"teur": [TEUR]}}})
    assert [t["name"] for t in tables] == ["תיאור הבקשה"]
    row = tables[0]["rows"][0]
    assert row["מספר תיק"] == "1992/0699.03"
    assert row["shetahAtar"] == "838.0"
    # A nested array survives as JSON rather than being dropped or exploded.
    assert row["baaleiInyanList"].startswith("[") and "מלצר" in row["baaleiInyanList"]
    assert tables[0]["columns"][0] == "מספר תיק"


def test_no_extra_tables_when_no_tab_returned_rows():
    assert _extra_tables({"1992/0699.03": {"tabs": {"teur": []}}}) == []


# --------------------------------------------------------------------------
# The whole scrape
# --------------------------------------------------------------------------

def _install(monkeypatch, client):
    monkeypatch.setattr(_engine, "_Client", lambda **kw: client)
    return client


def test_single_file_scrape_builds_one_row_and_tab_tables(monkeypatch):
    _install(monkeypatch, FakeClient({
        PROC_SEARCH: [SEARCH_HIT],
        PROC_ARCHIV: [DOC_A],
        _engine.PROC_TEUR: [TEUR],
    }))
    result = scrape_ykpubdata(corpus="tik", tik_num="1992/0699.03",
                              tik_tabs=["teur"])
    assert len(result.rows) == 1
    assert result.rows[0]["שימוש"] == "מגורים"
    assert result.rows[0]["מספר מסמכים"] == "1"
    assert result.collector_name == "ykpubdata-1992-0699.03"
    # The documents table first, then the per-tab tables a single file gets.
    tables = {t["name"]: t for t in result.tables}
    assert list(tables) == [DOCUMENT_TABLE, "תיאור הבקשה"]
    assert tables[DOCUMENT_TABLE]["rows"][0]["קישור למסמך"].endswith("AAAA")
    assert tables[DOCUMENT_TABLE]["rows"][0]["מספר תיק"] == "1992/0699.03"
    assert result.warning is None
    # Phase 1 links to the documents, it does not mirror them.
    assert result.attachments == []


def test_the_register_ships_one_table_only(monkeypatch):
    """OVER folds a dataset's resources into ONE NEON append table, so a second
    resource here would merge into the register's table rather than stand
    beside it. That is why the documents are their own dataset."""
    client = _discovery_client()
    client.responses[_engine.PROC_TEUR] = [TEUR]
    client.responses[PROC_ARCHIV] = [DOC_A]
    _install(monkeypatch, client)
    result = scrape_ykpubdata(corpus="all", discovery=["streets"],
                              tik_tabs=["teur"], enrich_documents=True)
    assert result.tables == []
    assert all(r["שימוש"] == "מגורים" for r in result.rows)
    assert [f["name"] for f in result.fields] == _engine.COLUMNS


def test_the_documents_corpus_is_a_dataset_of_documents(monkeypatch):
    client = _discovery_client()
    client.responses[PROC_ARCHIV] = [DOC_A, DOC_B]
    _install(monkeypatch, client)
    register = scrape_ykpubdata(corpus="all", discovery=["streets", "tabas"],
                                enrich_documents=False)
    documents = scrape_ykpubdata(corpus="documents",
                                 discovery=["streets", "tabas"])
    assert [f["name"] for f in documents.fields] == DOCUMENT_COLUMNS
    assert documents.collector_name == "ykpubdata-documents"
    assert documents.tables == []
    # Two documents per file, and every one joins back to a register row.
    assert len(documents.rows) == 2 * len(register.rows)
    assert ({r["מספר תיק"] for r in documents.rows}
            == {r["מספר תיק"] for r in register.rows})


def test_the_documents_corpus_ignores_tabs_and_cannot_be_switched_off(monkeypatch):
    """Its rows ARE the documents, and the register's columns are the other
    dataset's job — paying for a tab here buys nothing."""
    client = _discovery_client()
    client.responses[PROC_ARCHIV] = [DOC_A]
    client.responses[_engine.PROC_TEUR] = [TEUR]
    _install(monkeypatch, client)
    result = scrape_ykpubdata(corpus="documents", discovery=["streets"],
                              tik_tabs=["teur"], enrich_documents=False)
    assert result.rows and all(r["קישור למסמך"] for r in result.rows)
    assert _engine.PROC_TEUR not in [proc for proc, _ in client.calls]


def test_an_empty_documents_corpus_warns(monkeypatch):
    client = _discovery_client()
    client.responses[PROC_ARCHIV] = []
    _install(monkeypatch, client)
    result = scrape_ykpubdata(corpus="documents", discovery=["streets"])
    assert result.rows == []
    assert result.warning and "מסמכים" in result.warning


def test_a_missing_file_warns_instead_of_publishing_a_bare_row(monkeypatch):
    _install(monkeypatch, FakeClient({PROC_SEARCH: []}))
    result = scrape_ykpubdata(corpus="tik", tik_num="9999/9999.99")
    assert result.warning and "9999/9999.99" in result.warning


def test_a_file_url_without_a_number_is_rejected(monkeypatch):
    _install(monkeypatch, FakeClient())
    result = scrape_ykpubdata(corpus="tik", tik_num="")
    assert result.rows == []
    assert result.warning and "TikNum" in result.warning


def test_corpus_scrape_unions_axes_and_caps(monkeypatch):
    client = _discovery_client()
    client.responses[PROC_ARCHIV] = [DOC_A]
    _install(monkeypatch, client)
    result = scrape_ykpubdata(corpus="all", discovery=["streets", "tabas"],
                              max_docs=2)
    assert len(result.rows) == 2
    assert all(r["מספר מסמכים"] == "1" for r in result.rows)
    assert result.collector_name == "ykpubdata-rishui"


def test_an_empty_sweep_warns_rather_than_publishing_nothing(monkeypatch):
    _install(monkeypatch, FakeClient({PROC_STREETS: [], PROC_TABAS: []}))
    result = scrape_ykpubdata(corpus="all")
    assert result.rows == []
    assert result.warning and "לא נמצאו תיקים" in result.warning


def test_rate_limiting_is_reported_on_the_version(monkeypatch):
    client = _discovery_client()
    client.bans = 3
    _install(monkeypatch, client)
    result = scrape_ykpubdata(corpus="all", discovery=["streets"],
                              enrich_documents=False)
    assert result.warning and "3" in result.warning


def test_documents_can_be_switched_off_per_dataset(monkeypatch):
    """Two calls per file is the bulk of a full run, so a dataset that only
    wants the register can drop them."""
    client = _discovery_client()
    client.responses[PROC_ARCHIV] = [DOC_A]
    _install(monkeypatch, client)
    result = scrape_ykpubdata(corpus="all", discovery=["streets"],
                              enrich_documents=False)
    assert PROC_ARCHIV not in [proc for proc, _ in client.calls]
    # We never looked, so the count is empty — "0" would claim the file has
    # no documents, which we don't know.
    assert all(r["מספר מסמכים"] == "" for r in result.rows)
    # …and no documents table is published at all, rather than an empty one.
    assert result.tables == []


def test_unused_search_axes_are_sent_as_null_not_empty_string():
    """The stored proc matches an empty string literally and returns nothing
    for it — the site's own form sends null for every unused field. This
    exercises the real client's parameter building, not the fake's."""
    client = _engine._Client()
    sent: list[tuple[int, dict]] = []
    client.call = lambda proc, params: sent.append((proc, params)) or []
    try:
        client.search(SYS, rehovCode="1")
    finally:
        client.close()
    proc, params = sent[0]
    assert proc == PROC_SEARCH
    assert params["rehovCode"] == "1"
    assert params["systemId"] == SYS
    assert all(params[axis] is None for axis in
               ("misparTik", "gush", "helka", "mispBait", "mezahe", "migrash"))


def test_the_default_discovery_leads_with_the_exhaustive_parcel_axis(monkeypatch):
    """No axis reaches everything: measured live, the street axis alone missed
    ~25% of files (no address row / street codes the site's own list omits) and
    the parcel axis alone misses ~10% (no גוש/חלקה record). The parcel axis
    leads because it is the exhaustive one and fills גוש/מחלקה on the row."""
    client = FakeClient({
        PROC_GUSHIM: [{"gush": 30001}],
        PROC_HELKOT: [{"helka": 1}],
        PROC_TABAS: [{"mezahe": "2465"}],
        PROC_STREETS: [{"Semel": "1", "StreetName": "המלאכה"}],
        PROC_SEARCH: lambda p: ([dict(SEARCH_HIT, tik_num="A/1.00")]
                                if p.get("gush") else []),
    })
    _install(monkeypatch, client)
    result = scrape_ykpubdata(corpus="all", discovery=_engine.AXES,
                              enrich_documents=False)
    # The parcel axis found it first, so it owns the provenance columns.
    assert result.rows[0]["אופן איתור"] == "גוש/חלקה"
    assert result.rows[0]["גוש"] == "30001"
    # …and all three axes still run, because none of them is complete alone.
    procs = [proc for proc, _ in client.calls]
    assert procs.index(PROC_GUSHIM) < procs.index(PROC_TABAS) < procs.index(PROC_STREETS)


def test_gush_axis_builds_pairs_from_the_parcel_proc():
    client = FakeClient({
        PROC_GUSHIM: [{"gush": 30001}],
        PROC_HELKOT: [{"helka": 1}, {"helka": 5040}, {"helka": 1}],
        PROC_SEARCH: lambda p: ([dict(SEARCH_HIT, tik_num="A/1.00")]
                                if p.get("helka") == "40" else []),
    })
    files = discover_tikim(client, SYS, ["gushim"], lambda *a: None)
    assert sorted(files) == ["A/1.00"]
    assert files["A/1.00"]["_extra"] == {"אופן איתור": "גוש/חלקה",
                                         "גוש": "30001", "מחלקה": "40"}
    # The שומא offset is undone and the duplicate parcel searched once.
    searched = [p["helka"] for proc, p in client.calls if proc == PROC_SEARCH]
    assert searched == ["1", "40"]


def test_download_session_speaks_the_downloader_protocol():
    """A plain requests.Session here would silently fail every download to
    None (lessons #11), and the archive host needs the Referer."""
    session = _engine.make_download_session()
    try:
        assert callable(session.download_file)
        assert callable(session.make_thread_downloader)
        assert callable(session.close)
        assert session._headers["Referer"].startswith("https://ykpubdata.")
        assert "Origin" not in session._headers
    finally:
        session.close()


@pytest.mark.parametrize("bad", [None, "", 0])
def test_rows_survive_null_heavy_search_hits(bad):
    hit = {k: bad for k in SEARCH_HIT}
    hit["tik_num"] = "A/1.00"
    row = _row_for_tik("A/1.00", {"_search": hit, "_extra": {}},
                       {"documents": [], "tabs": {}}, SYS)
    assert row["מספר תיק"] == "A/1.00"
    assert row["סטטוס"] == ""
