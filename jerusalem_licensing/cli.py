"""Command-line trigger: the same four modes the Python API exposes.

    python -m jerusalem_licensing all     --max-docs 50 --out register.csv
    python -m jerusalem_licensing new     --frontier 2026=2026/0200.00
    python -m jerusalem_licensing status  --targets targets.txt --status "נדונה בוועדת המשנה"
    python -m jerusalem_licensing item    2026/0100.00 --tabs teur,gush_helka --json -

Everything writes UTF-8 with a BOM when it writes CSV, because the audience for
this data opens it in Excel and Excel reads a BOM-less Hebrew CSV as mojibake.

Exit codes: 0 = rows returned, 3 = the run completed but found nothing (with the
reason on stderr), 1 = an actual failure. The middle one exists because "no new
files this week" is a normal outcome for the ``new`` mode and a cron job should
be able to tell it apart from a breakage without parsing text.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import sys

from .engine import SAMPLE_COLUMN, scrape_ykpubdata

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_EMPTY = 3


def _parse_frontier(values: list[str] | None) -> dict:
    """``["2026=2026/0200.00", "2025=2025/0512.00"]`` → ``{...}``."""
    out: dict[str, str] = {}
    for raw in values or []:
        prefix, sep, top = str(raw).partition("=")
        if not sep:
            raise argparse.ArgumentTypeError(
                f"--frontier expects <series>=<highest key>, got {raw!r}")
        out[prefix.strip()] = top.strip()
    return out


def _read_targets(path: str) -> list[str]:
    """One file number per line; blank lines and #comments ignored."""
    if path == "-":
        lines = sys.stdin.read().splitlines()
    else:
        with open(path, encoding="utf-8-sig") as fh:
            lines = fh.read().splitlines()
    return [ln.strip() for ln in lines if ln.strip() and not ln.startswith("#")]


def _write_csv(path: str, columns: list[str], rows: list[dict]) -> None:
    stream = sys.stdout if path == "-" else open(path, "w", encoding="utf-8-sig",
                                                 newline="")
    try:
        writer = csv.DictWriter(stream, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({c: row.get(c, "") for c in columns})
    finally:
        if stream is not sys.stdout:
            stream.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jerusalem_licensing",
        description="סקרייפר תיקי רישוי ובנייה — עיריית ירושלים",
    )
    parser.add_argument("mode", choices=["all", "new", "status", "item"],
                        help="scope of the run — see docs/API.md")
    parser.add_argument("target", nargs="?",
                        help="file number, for mode=item (e.g. 2026/0100.00)")
    parser.add_argument("--corpus", choices=["all", "documents", "tik"], default=None,
                        help="grain of the result: register rows, document rows, or "
                             "one file with its tabs. Defaults to 'tik' for mode=item "
                             "and 'all' otherwise")
    parser.add_argument("--status", default="",
                        help="label carried onto the result for mode=status")
    parser.add_argument("--targets", metavar="PATH",
                        help="file of file-numbers for mode=status ('-' for stdin)")
    parser.add_argument("--frontier", action="append", metavar="SERIES=KEY",
                        help="highest key already held, per series, for mode=new "
                             "(repeatable, e.g. --frontier 2026=2026/0200.00)")
    parser.add_argument("--axes", default="gushim,tabas",
                        help="discovery axes for mode=all (default: gushim,tabas; "
                             "add streets for maximum coverage)")
    parser.add_argument("--tabs", default="",
                        help="per-file detail tabs, comma-separated "
                             "(teur,ktovet,gush_helka,hahlatot,tnaim,tahalichim,seker)")
    parser.add_argument("--documents", action="store_true",
                        help="fetch each file's document list (one extra call per file)")
    parser.add_argument("--max-docs", type=int, default=0,
                        help="cap DISCOVERY at N files (0 = no cap). Never truncates "
                             "a named target list.")
    parser.add_argument("--rps", type=float, default=2.0,
                        help="requests per second (default 2.0 — measured safe)")
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--out", default="-",
                        help="CSV output path ('-' for stdout, the default)")
    parser.add_argument("--json", metavar="PATH",
                        help="also write the full result as JSON ('-' for stdout)")
    parser.add_argument("--quiet", action="store_true", help="no progress on stderr")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.WARNING,
                        format="%(asctime)s %(levelname)s %(message)s")

    def progress(**kw):
        if not args.quiet:
            print(f"[{kw.get('phase','')}] {kw.get('message','')}", file=sys.stderr)

    targets = _read_targets(args.targets) if args.targets else []
    if args.mode == "status" and not targets:
        print("mode=status needs --targets (a file of file numbers)", file=sys.stderr)
        return EXIT_FAILED
    if args.mode == "item" and not args.target:
        print("mode=item needs a file number, e.g. 2026/0100.00", file=sys.stderr)
        return EXIT_FAILED

    # "one file" on the command line means the file WITH its tabs and documents.
    # Under the register grain those get collected and then dropped — the tabs
    # only fill the row's columns and the documents are a different grain — so
    # asking for one file and being handed one flat row is a trap. An explicit
    # --corpus still wins.
    corpus = args.corpus or ("tik" if args.mode == "item" else "all")

    try:
        result = scrape_ykpubdata(
            corpus=corpus,
            tik_num=args.target or "" if corpus == "tik" else "",
            run_mode=args.mode,
            run_item=args.target or "",
            run_status=args.status,
            run_targets=targets,
            run_frontier=_parse_frontier(args.frontier),
            discovery=[a.strip() for a in args.axes.split(",") if a.strip()],
            tik_tabs=[t.strip() for t in args.tabs.split(",") if t.strip()],
            enrich_documents=bool(args.documents) or corpus == "documents",
            max_docs=args.max_docs or None,
            requests_per_second=args.rps,
            concurrency=args.concurrency,
            progress_callback=progress,
        )
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return EXIT_FAILED

    if result.warning:
        print(f"warning: {result.warning}", file=sys.stderr)
    if not result.rows:
        return EXIT_EMPTY

    columns = [f["name"] for f in result.fields] or list(result.rows[0])
    _write_csv(args.out, columns, result.rows)
    if args.json:
        payload = json.dumps(result.as_dict(), ensure_ascii=False, indent=2)
        if args.json == "-":
            print(payload)
        else:
            with open(args.json, "w", encoding="utf-8") as fh:
                fh.write(payload)
    if not args.quiet:
        print(f"{len(result.rows)} rows · {result.stats.get('api_calls')} API calls · "
              f"{result.stats.get('rate_limit_hits')} rate-limit pauses · "
              f"sampled at {result.rows[0].get(SAMPLE_COLUMN, '?')}", file=sys.stderr)
    return EXIT_OK


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
