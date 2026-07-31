"""The command line: argument shapes, and the one default that isn't obvious.

No network — the scrape function is replaced. What is locked here is the
translation from arguments to a run, which is where a CLI quietly does something
other than what was asked.
"""
from __future__ import annotations

import os
import sys

import pytest

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from jerusalem_licensing import cli  # noqa: E402
from jerusalem_licensing.types import TabularResult  # noqa: E402


@pytest.fixture()
def calls(monkeypatch):
    """Capture the kwargs the CLI would run a scrape with."""
    seen: list[dict] = []

    def fake_scrape(**kwargs):
        seen.append(kwargs)
        return TabularResult(rows=[{"מספר תיק": "2026/0100.00"}],
                             fields=[{"name": "מספר תיק", "type": "text"}])

    monkeypatch.setattr(cli, "scrape_ykpubdata", fake_scrape)
    return seen


def test_one_file_means_the_file_with_its_tabs_not_a_flat_row(calls, tmp_path):
    """Under the register grain a single-file run collects the tabs and the
    documents and then drops them — the tabs only fill the row's columns and the
    documents are a different grain. Asking for one file and getting one flat
    row is the trap this default exists to close."""
    cli.main(["item", "2026/0100.00", "--tabs", "teur", "--documents",
              "--out", str(tmp_path / "o.csv"), "--quiet"])
    assert calls[0]["corpus"] == "tik"
    assert calls[0]["tik_num"] == "2026/0100.00"
    assert calls[0]["tik_tabs"] == ["teur"]

    # An explicit --corpus still wins.
    cli.main(["item", "2026/0100.00", "--corpus", "all",
              "--out", str(tmp_path / "o2.csv"), "--quiet"])
    assert calls[1]["corpus"] == "all"
    assert calls[1]["tik_num"] == ""


def test_the_other_modes_stay_on_the_register_grain(calls, tmp_path):
    cli.main(["all", "--max-docs", "5", "--out", str(tmp_path / "o.csv"), "--quiet"])
    assert calls[0]["corpus"] == "all"
    assert calls[0]["run_mode"] == "all"
    assert calls[0]["max_docs"] == 5


def test_frontier_pairs_parse_and_a_malformed_one_is_rejected():
    assert cli._parse_frontier(["2026=2026/0200.00", " 2025 = 2025/0512.00 "]) == {
        "2026": "2026/0200.00", "2025": "2025/0512.00"}
    assert cli._parse_frontier(None) == {}
    with pytest.raises(Exception):
        cli._parse_frontier(["2026"])


def test_a_target_list_ignores_blanks_and_comments(tmp_path):
    path = tmp_path / "targets.txt"
    path.write_text("# הערה\n2026/0100.00\n\n  2026/0101.00  \n", encoding="utf-8")
    assert cli._read_targets(str(path)) == ["2026/0100.00", "2026/0101.00"]


def test_a_status_run_without_a_list_is_refused_not_widened(calls, capsys):
    """Falling back to a full sweep here would turn a targeted request into a
    ten-hour one."""
    assert cli.main(["status", "--status", "X", "--quiet"]) == cli.EXIT_FAILED
    assert not calls


def test_an_empty_run_exits_3_so_cron_can_tell_it_from_a_breakage(monkeypatch, capsys):
    monkeypatch.setattr(cli, "scrape_ykpubdata", lambda **kw: TabularResult(
        rows=[], fields=[], warning="לא נמצאו תיקים חדשים באתר מעבר למה שכבר במאגר"))
    assert cli.main(["new", "--frontier", "2026=2026/0200.00", "--quiet"]) == cli.EXIT_EMPTY
    assert "לא נמצאו תיקים חדשים" in capsys.readouterr().err


def test_the_csv_is_written_with_a_bom_for_excel(calls, tmp_path):
    out = tmp_path / "o.csv"
    cli.main(["all", "--out", str(out), "--quiet"])
    assert out.read_bytes().startswith(b"\xef\xbb\xbf")
