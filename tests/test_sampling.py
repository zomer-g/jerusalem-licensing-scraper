"""Sampling: every reading is stamped, and a run can target what it reads.

The Jerusalem register is ~90k files behind an edge that tolerates ~2 requests a
second, so a full pass is a ten-hour job and is rarely the question. Two things
follow, and both are locked here.

**Every row carries when it was read.** Not once per run — per file, at the
moment that file was fetched, because a sweep spans hours. The stamp is what
makes a store of these rows a HISTORY rather than a snapshot: a row carrying its
own sample time differs from the previous reading of the same file, so an
append-only consumer keeps both instead of collapsing them.

**A run chooses what to read.** ``run_mode`` picks between the full sweep, a
walk forward through this year's numbering ("what's new"), a list of files the
caller supplies ("the ones at status X"), and one file. Measured live on 2026-07-31 and
relied on here: file numbers are issued in order within a year (2026/0181.00 …
2026/0200.00 were 20 consecutive hits) and the site's search matches misparTik
EXACTLY — no prefix matching — which is why "new" has to be a walk.

No network: every test drives the engine through the same FakeClient the other
pure tests use.
"""
from __future__ import annotations

import os
import re
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from ykpubdata import engine as _engine  # noqa: E402
from ykpubdata.engine import (  # noqa: E402
    COLUMNS, DOCUMENT_COLUMNS, PROC_ARCHIV, PROC_SEARCH, SAMPLE_COLUMN,
    SYSTEM_CODE_RISHUI, _split_key, discover_new, sample_stamp,
    scrape_ykpubdata, search_by_numbers,
)

if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from test_engine_pure import DOC_A, FakeClient, SEARCH_HIT  # noqa: E402

SYS = SYSTEM_CODE_RISHUI
STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def _install(monkeypatch, client):
    monkeypatch.setattr(_engine, "_Client", lambda **kw: client)
    return client


# ── the stamp ────────────────────────────────────────────────────────────────

def test_the_stamp_is_sortable_utc():
    # UTC with an explicit Z: workers run on machines whose timezone is not
    # ours to assume, and sorting naive local stamps from two machines is
    # silently wrong. Text-sortable, so ordering needs no parsing.
    assert STAMP.match(sample_stamp())


def test_every_table_carries_the_sample_column():
    # Both grains. A consumer collapsing the history to "one row per item, its
    # newest sample" orders by this column, so a table without it silently
    # cannot be read that way at all — see docs/API.md.
    assert SAMPLE_COLUMN in COLUMNS
    assert SAMPLE_COLUMN in DOCUMENT_COLUMNS


def test_a_register_row_is_stamped_when_its_file_was_read(monkeypatch):
    _install(monkeypatch, FakeClient({PROC_SEARCH: [SEARCH_HIT],
                                      PROC_ARCHIV: [DOC_A]}))
    result = scrape_ykpubdata(corpus="tik", tik_num="1992/0699.03")
    assert STAMP.match(result.rows[0][SAMPLE_COLUMN])
    # The documents ride along stamped with their file's reading, so a scan
    # that appears between two readings is visible as a row that only exists
    # from the later one onwards.
    docs = next(t for t in result.tables
                if t["name"] == _engine.DOCUMENT_TABLE)
    assert docs["rows"][0][SAMPLE_COLUMN] == result.rows[0][SAMPLE_COLUMN]


def test_two_readings_of_one_file_differ_only_in_the_stamp(monkeypatch):
    """Which is exactly what makes the second one a new row rather than a
    duplicate OVER drops."""
    stamps = iter(["2026-07-01T10:00:00Z", "2026-08-01T10:00:00Z"])
    monkeypatch.setattr(_engine, "sample_stamp", lambda: next(stamps, "2026-09-01T00:00:00Z"))
    _install(monkeypatch, FakeClient({PROC_SEARCH: [SEARCH_HIT]}))
    first = scrape_ykpubdata(corpus="tik", tik_num="1992/0699.03",
                             enrich_documents=False).rows[0]

    stamps = iter(["2026-08-01T10:00:00Z"])
    _install(monkeypatch, FakeClient({PROC_SEARCH: [SEARCH_HIT]}))
    second = scrape_ykpubdata(corpus="tik", tik_num="1992/0699.03",
                              enrich_documents=False).rows[0]

    assert first[SAMPLE_COLUMN] != second[SAMPLE_COLUMN]
    assert {k: v for k, v in first.items() if k != SAMPLE_COLUMN} == \
           {k: v for k, v in second.items() if k != SAMPLE_COLUMN}


# ── mode: one file ───────────────────────────────────────────────────────────

def test_item_mode_reads_exactly_one_file(monkeypatch):
    client = _install(monkeypatch, FakeClient({
        PROC_SEARCH: lambda p: ([dict(SEARCH_HIT, tik_num=p["misparTik"])]
                                if p.get("misparTik") == "2026/0100.00" else []),
    }))
    result = scrape_ykpubdata(corpus="all", run_mode="item",
                              run_item=" 2026/0100.00 ", enrich_documents=False)
    assert [r["מספר תיק"] for r in result.rows] == ["2026/0100.00"]
    # One search. No discovery axis is touched — that is the entire point.
    assert [proc for proc, _ in client.calls] == [PROC_SEARCH]


def test_item_mode_warns_when_the_file_is_gone(monkeypatch):
    _install(monkeypatch, FakeClient({PROC_SEARCH: []}))
    result = scrape_ykpubdata(corpus="all", run_mode="item", run_item="1900/9999.00")
    assert result.rows == []
    assert "לא נמצא" in (result.warning or "")
    # An empty result still describes this corpus's schema, or the worker
    # can't tell whose empty run it is.
    assert [f["name"] for f in result.fields] == COLUMNS


def test_item_mode_without_a_number_does_not_fall_back_to_a_full_sweep(monkeypatch):
    client = _install(monkeypatch, FakeClient({}))
    result = scrape_ykpubdata(corpus="all", run_mode="item", run_item="")
    assert result.rows == [] and result.warning
    assert client.calls == []


# ── mode: by status (targets supplied by OVER) ───────────────────────────────

def test_status_mode_reads_only_the_files_it_was_given(monkeypatch):
    wanted = ["2026/0100.00", "2026/0101.00", "2026/0102.00"]
    client = _install(monkeypatch, FakeClient({
        PROC_SEARCH: lambda p: ([dict(SEARCH_HIT, tik_num=p["misparTik"])]
                                if p.get("misparTik") in wanted else []),
    }))
    result = scrape_ykpubdata(corpus="all", run_mode="status",
                              run_status="נדונה בוועדת המשנה",
                              run_targets=wanted, enrich_documents=False)
    assert [r["מספר תיק"] for r in result.rows] == wanted
    assert len(client.calls) == len(wanted)


def test_a_named_target_list_is_never_truncated_by_the_sample_cap(monkeypatch):
    """max_docs bounds DISCOVERY. A "the files at status X" run that quietly
    read the first 50 of them would publish under a label that says otherwise."""
    wanted = [f"2026/{n:04d}.00" for n in range(100, 110)]
    _install(monkeypatch, FakeClient({
        PROC_SEARCH: lambda p: [dict(SEARCH_HIT, tik_num=p["misparTik"])],
    }))
    result = scrape_ykpubdata(corpus="all", run_mode="status", run_status="X",
                              run_targets=wanted, max_docs=3,
                              enrich_documents=False)
    assert len(result.rows) == len(wanted)


def test_status_mode_with_no_targets_refuses_rather_than_sweeping(monkeypatch):
    """The list is the caller's instruction. If its own lookup failed,
    re-sweeping the whole city is the opposite of what was asked — for ten
    hours."""
    client = _install(monkeypatch, FakeClient({}))
    result = scrape_ykpubdata(corpus="all", run_mode="status",
                              run_status="נפתח תיק רישוי", run_targets=[])
    assert result.rows == []
    assert "לא התקבלה רשימת תיקים" in (result.warning or "")
    assert client.calls == []


def test_targets_that_no_longer_exist_are_simply_absent(monkeypatch):
    client = FakeClient({
        PROC_SEARCH: lambda p: ([dict(SEARCH_HIT, tik_num=p["misparTik"])]
                                if p.get("misparTik") == "2026/0100.00" else []),
    })
    files = search_by_numbers(client, SYS, ["2026/0100.00", "1900/9999.00"],
                              lambda *a: None)
    assert list(files) == ["2026/0100.00"]
    assert STAMP.match(files["2026/0100.00"]["_sampled_at"])


# ── mode: what's new (walk the numbering forward) ────────────────────────────

def test_split_key_reads_the_year_serial_and_suffix():
    assert _split_key("2026/0180.00") == ("2026", 180, ".00")
    assert _split_key("2026/0180") == ("2026", 180, "")
    assert _split_key("not-a-key") is None
    assert _split_key("2026/abc.00") is None


def test_new_mode_walks_forward_from_what_over_already_holds(monkeypatch):
    """The frontier is the whole instruction: start past the highest number the
    caller already holds, stop when the misses say the series has ended."""
    monkeypatch.setattr(_engine, "_NEW_WALK_MISSES", 3)
    monkeypatch.setattr(_engine, "_SWEEP_CHUNK", 4)
    existing = {"2026/0201.00", "2026/0202.00"}
    client = FakeClient({
        PROC_SEARCH: lambda p: ([dict(SEARCH_HIT, tik_num=p["misparTik"])]
                                if p.get("misparTik") in existing else []),
    })
    files = discover_new(client, SYS, {"2026": "2026/0200.00"}, lambda *a: None,
                         misses=3)
    assert sorted(files) == ["2026/0201.00", "2026/0202.00"]
    probed = [p["misparTik"] for _proc, p in client.calls]
    # Nothing at or below the frontier is re-read — the caller already holds
    # those, and re-reading them is what the OTHER modes are for.
    assert all(n > "2026/0200.00" for n in probed if n.startswith("2026/"))
    # The walk is bounded per series: it stops a few numbers past the last hit,
    # not at the end of the number space.
    assert len([n for n in probed if n.startswith("2026/")]) < 20
    assert files["2026/0201.00"]["_extra"]["אופן איתור"] == "סדרה"


def test_the_walk_does_not_inherit_a_sub_files_suffix(monkeypatch):
    """The frontier is a lexicographic max, and a suffix is not a series —
    1992/0699.03 is a later request on file 0699, not the third file. Inheriting
    .03 would send the walk probing 2026/0201.03, 0202.03 … which mostly don't
    exist, so a year full of new files would come back empty."""
    monkeypatch.setattr(_engine, "_SWEEP_CHUNK", 4)
    client = FakeClient({
        PROC_SEARCH: lambda p: ([dict(SEARCH_HIT, tik_num=p["misparTik"])]
                                if p["misparTik"] == "2026/0201.00" else []),
    })
    files = discover_new(client, SYS, {"2026": "2026/0200.03"}, lambda *a: None,
                         misses=2)
    assert "2026/0201.00" in files
    assert all(n.endswith(".00") for _proc, p in client.calls
               for n in [p["misparTik"]])


def test_new_mode_walks_a_year_it_has_never_seen_from_the_start(monkeypatch):
    """January's first run must not be blind until a file happens to turn up."""
    monkeypatch.setattr(_engine, "_NEW_WALK_MISSES", 2)
    monkeypatch.setattr(_engine, "_SWEEP_CHUNK", 3)
    seen = []

    def search(p):
        seen.append(p["misparTik"])
        return []

    client = FakeClient({PROC_SEARCH: search})
    discover_new(client, SYS, {}, lambda *a: None, misses=2)
    from datetime import datetime, timezone
    year = datetime.now(timezone.utc).year
    assert f"{year}/0001.00" in seen
    assert f"{year - 1}/0001.00" in seen


def test_new_mode_reports_nothing_new_instead_of_publishing_an_empty_version(monkeypatch):
    _install(monkeypatch, FakeClient({PROC_SEARCH: []}))
    result = scrape_ykpubdata(corpus="all", run_mode="new",
                              run_frontier={"2026": "2026/0200.00"})
    assert result.rows == []
    assert "לא נמצאו תיקים חדשים" in (result.warning or "")


# ── the modes don't leak into the wrong dataset ──────────────────────────────

def test_a_single_file_dataset_ignores_a_run_mode(monkeypatch):
    """It IS one file — there is nothing to target within it, and honouring
    run_mode there would read some other file than the one asked for."""
    _install(monkeypatch, FakeClient({PROC_SEARCH: [SEARCH_HIT]}))
    result = scrape_ykpubdata(corpus="tik", tik_num="1992/0699.03",
                              run_mode="item", run_item="2026/0100.00",
                              enrich_documents=False)
    assert [r["מספר תיק"] for r in result.rows] == ["1992/0699.03"]


def test_the_documents_corpus_can_be_targeted_and_stays_documents(monkeypatch):
    _install(monkeypatch, FakeClient({
        PROC_SEARCH: lambda p: [dict(SEARCH_HIT, tik_num=p["misparTik"])],
        PROC_ARCHIV: [DOC_A],
    }))
    result = scrape_ykpubdata(corpus="documents", run_mode="item",
                              run_item="2026/0100.00")
    assert [f["name"] for f in result.fields] == DOCUMENT_COLUMNS
    assert result.rows and result.rows[0]["מספר תיק"] == "2026/0100.00"
    assert STAMP.match(result.rows[0][SAMPLE_COLUMN])


# ── progress reporting during a long phase ───────────────────────────────────

def test_the_enrichment_phase_reports_while_it_runs(monkeypatch):
    """The phase that takes two thirds of a full run used to report nothing
    until it finished: it was built on map(), whose results all arrive at once,
    so the counter below only started after the LAST file came back. A 32-hour
    phase was a black box, and a healthy run looked exactly like a dead one."""
    seen = []
    _install(monkeypatch, FakeClient({
        PROC_SEARCH: lambda p: [dict(SEARCH_HIT, tik_num=p["misparTik"])],
    }))
    monkeypatch.setattr(_engine, "_SWEEP_CHUNK", 1000)
    targets = [f"2026/{n:04d}.00" for n in range(1, 251)]

    def progress(**kw):
        if kw.get("phase") == "scraping" and "תיקים:" in (kw.get("message") or ""):
            seen.append((kw["current"], kw["total"]))

    result = scrape_ykpubdata(corpus="all", run_mode="status", run_targets=targets,
                              tik_tabs=["teur"], enrich_documents=False,
                              progress_callback=progress)
    assert len(result.rows) == 250
    # Reported every 100 files plus a final one — not a single report at the end.
    assert seen == [(100, 250), (200, 250), (250, 250)]


def test_results_are_keyed_by_their_file_not_by_completion_order(monkeypatch):
    """imap yields as each completes, so order is not input order. Every row
    must still carry ITS OWN file's data — the failure this guards against is
    silent and total: every row correct in shape, wrong in content."""
    _install(monkeypatch, FakeClient({
        PROC_SEARCH: lambda p: [dict(SEARCH_HIT, tik_num=p["misparTik"])],
        _engine.PROC_TEUR: lambda p: [{"shemSchuna": "שכונה-" + p["tikNum"]}],
    }))
    targets = ["2026/0100.00", "2026/0101.00", "2026/0102.00"]
    result = scrape_ykpubdata(corpus="all", run_mode="status", run_targets=targets,
                              tik_tabs=["teur"], enrich_documents=False)
    for row in result.rows:
        assert row["שכונה"] == "שכונה-" + row["מספר תיק"]
