"""ykpubdata.jerusalem.muni.il — תיקי רישוי ובנייה של עיריית ירושלים.

The Jerusalem municipality's public building-licensing files (תיק רישוי בנייה).
The site is a hash-routed React SPA; everything it shows comes from one open DB
gateway:

    POST https://jerbasicserviceapi.jerusalem.muni.il/api/Db/ExecuteGetJSON
    {"ProcName": <int>, "Cnn": "cnnGisYk", "Parameters": {...}}  → [rows]

Anonymous, stateless, ``Access-Control-Allow-Origin: *``, no cookies and no
captcha — but it sits behind Akamai, which **403s a bare client** (a browser
User-Agent is mandatory) and **bans an IP that sustains too many requests** for
several minutes. Everything in this engine is paced through ``_Client`` for
that reason; see ``_RATE_*`` below.

There is no "list every file" endpoint. The site only ever answers a *search*
(proc 242700437), and a search needs at least one axis. So the corpus is
discovered by exhausting the axes the site's own search form offers:

    gushim   proc 242700424 → 896 blocks, proc 242700425 → their parcels;
             searching (gush, helka) returns every תיק on that parcel. ~63k
             pairs — the exhaustive axis, and the default primary one.
    tabas    proc 242700427 → ~10k תב"ע identifiers; searching a mezahe
             returns every תיק under that plan.
    streets  proc 242700426 → ~3,760 streets; searching a rehovCode with no
             house number returns every תיק on that street.

No axis reaches everything, which is why discovery is a union. Measured live
on 2026-07-31: of 63 files found by the parcel axis, 13 carried no address row
at all and 3 sat on street codes missing from the site's own street list — so
the street axis alone missed ~25%. Mirrored, of 120 files found by the street
and plan axes, 12 carried no גוש/חלקה record, so the parcel axis alone misses
~10%. Every list is fetched from the site on each run; none is stored here.

A search hit already carries the file's number, status, type and status date,
so the axes alone build the register. Everything past that costs one API call
per file and is therefore what makes a full run long: the *documents* and each
*tab* in ``tik_tabs``. Both are optional, so a run can be as thin or as rich as
it is willing to wait for.

``corpus`` picks the GRAIN of the result — what one row is:

    "all"        the register — one row per תיק
    "documents"  one row per document, joined back on מספר תיק
    "tik"        a single file: its row, its documents and its tabs as
                 ride-along tables

A single modern file holds 40+ scans, so the documents are never packed into a
register row: a cell holding 40 links is a column no query can use. Only the
links are collected; the bytes are downloaded only if the caller asks
(``download_files``) and does the downloading itself.

``run_mode`` picks the SCOPE — which files a run reads. A full pass over the
register is hours at the rate this edge tolerates, and is rarely the question:

    "all"      sweep the discovery axes (the honest full pass)
    "new"      walk each year's numbering past ``run_frontier`` — what the site
               has and you don't
    "status"   re-read ``run_targets``, a list of file numbers you supply
    "item"     re-read one file

Every mode returns rows in the SAME shape. A targeted run reports on the files
it read and says nothing about the ones it didn't — which is why every row
carries ``תאריך דגימה``, the moment THAT file was read.

Documents live on ``jerarchivews.jerusalem.muni.il/api/items/<GUID>`` — no
extension in the URL and ``docExtension`` is usually empty, so the real type is
only knowable from the response headers. That host 404s without a ``Referer``
and 403s whenever an ``Origin`` header is present, which is why
``make_download_session`` exists even though this package only links to files.

``httpx`` is imported lazily *inside* the functions that use it, so importing
this module costs nothing and fails nowhere.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any, Callable, Iterable
from urllib.parse import parse_qs, urlparse

from .types import FileAttachment, TabularResult

logger = logging.getLogger(__name__)

_HOSTS = {"ykpubdata.jerusalem.muni.il"}

SITE = "https://ykpubdata.jerusalem.muni.il"
API = "https://jerbasicserviceapi.jerusalem.muni.il/api/Db/ExecuteGetJSON"
ARCHIVE_HOST = "jerarchivews.jerusalem.muni.il"
CNN = "cnnGisYk"

SYSTEM_CODE_RISHUI = "26400046"

# Stored procedures, named as the SPA names them. Parameter casing is NOT
# consistent between them and is not ours to normalise — each proc is called
# with exactly the keys the site sends.
PROC_GUSHIM = 242700424        # fetchGushimList        {}
PROC_HELKOT = 242700425        # fetchHelkotByGushId    {gushId}
PROC_STREETS = 242700426       # fetchStreetsList       {}
PROC_TABAS = 242700427         # fetchTabaList          {systemCode}
PROC_SEARCH = 242700437        # fetchTikRushiData      {misparTik,gush,...}
PROC_TEUR = 242700447          # תיאור הבקשה            {tikNum,systemCode}
PROC_TNAIM = 242700450         # תנאים                  {TikNum}
PROC_TAHALICHIM = 242700451    # תהליכים                {SystemID,TikNum}
PROC_ARCHIV = 242700452        # מסמכי ארכיון           {sysId,tikNum}
PROC_HAHLATOT = 242700453      # החלטות                 {systemID,tikNum}
PROC_SEKER = 242700454         # סקר                    {SystemId,TikNum}
PROC_KTOVET = 242700455        # כתובת                  {systemId,tikNum}
PROC_GUSH_HELKA = 242700456    # גושים וחלקות           {SystemId,TikNum}
PROC_HEITER = 242700628        # מסמכי היתר             {sysId,tikNum}

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

# Akamai serves an "Access Denied" page to a client with no browser UA, and the
# gateway itself wants the SPA's own Origin/Referer.
_HEADERS = {
    "User-Agent": _UA,
    "Content-Type": "application/json",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "he-IL,he;q=0.9",
    "Origin": SITE,
    "Referer": SITE + "/",
}

# Pacing defaults. Measured on 2026-07-31: a single call costs ~0.3-0.6s, ~2
# req/s ran clean for hundreds of calls, and 3.6 and 6 req/s each earned a
# multi-minute IP ban within a couple of hundred requests. These are
# deliberately gentle — a full sweep is a long, polite background job.
_RATE_DEFAULT_RPS = 2.0
_RATE_DEFAULT_CONCURRENCY = 4
# A 403 means "banned for a while", not "retry now" — a measured ban lasted
# ~9.5 minutes, and polling through it neither shortened nor extended it. Back
# off past that, and slow the steady-state rate down each time so a run that
# hits the limit converges on a rate the edge tolerates instead of earning the
# next ban immediately.
_BAN_BACKOFF_SECONDS = (180, 420, 660, 900, 900, 900)
_BAN_RATE_DECAY = 0.6
_RATE_FLOOR_RPS = 0.4
_MAX_ATTEMPTS = 6
_TIMEOUT = 90.0

# Discovery axes. Order matters: the first axis to find a file wins the
# provenance columns, so the exhaustive parcel axis leads — it is the one that
# also fills גוש/מחלקה on the row.
AXES = ("gushim", "tabas", "streets")

# Per-file tabs that can be fanned out into their own tables.
TAB_PROCS: dict[str, tuple[int, Callable[[str, str], dict[str, Any]], str]] = {
    "teur": (PROC_TEUR, lambda t, s: {"tikNum": t, "systemCode": s}, "תיאור הבקשה"),
    "ktovet": (PROC_KTOVET, lambda t, s: {"systemId": s, "tikNum": t}, "כתובות"),
    "gush_helka": (PROC_GUSH_HELKA, lambda t, s: {"SystemId": s, "TikNum": t},
                   "גושים וחלקות"),
    "hahlatot": (PROC_HAHLATOT, lambda t, s: {"systemID": s, "tikNum": t}, "החלטות"),
    "tnaim": (PROC_TNAIM, lambda t, s: {"TikNum": t}, "תנאים"),
    "tahalichim": (PROC_TAHALICHIM, lambda t, s: {"SystemID": s, "TikNum": t},
                   "תהליכים"),
    "seker": (PROC_SEKER, lambda t, s: {"SystemId": s, "TikNum": t}, "סקר"),
}

# WHEN this row's file was read, stamped PER FILE at the moment its data was
# fetched — not once per run. A full sweep takes hours, so a single run-start
# timestamp would be wrong by most of a working day for most of the rows.
#
# This column is also what makes the archive a sampling HISTORY rather than a
# table of current state. A store that dedups a row on the hash of the whole
# row, so a row carrying its own sample time is new every time: re-reading a
# file lands as an ADDITIONAL row beside its earlier readings instead of being
# swallowed as a duplicate, and the sequence of a file's rows is the sequence of
# its readings. Every table this engine emits carries it, so a consumer can
# collapse the history back to one row per file (newest sample of each) or read
# a single file's history in order — see docs/API.md.
#
# A column name is a wire contract: renaming this strands the column that every
# history query orders by.
SAMPLE_COLUMN = "תאריך דגימה"

# Column order for the register table. Hebrew, because that is what the
# site shows and what every consumer of this register reads. ONE row per תיק.
# The documents live in their own table (DOCUMENT_COLUMNS below), joined back
# on מספר תיק — a file can hold 40+ scans, and packing those into a cell makes
# a column no query can use.
COLUMNS = [
    "מספר תיק",
    "מזהה פנימי",
    "סטטוס",
    "קוד סטטוס",
    "תאריך סטטוס",
    "סוג בקשה",
    "קוד סוג בקשה",
    "מהות הבקשה",
    "שימוש",
    "שטח אתר",
    "רחוב",
    "מספר בית",
    "שכונה",
    "תיאור מקום",
    "גוש",
    "מחלקה",
    "עד חלקה",
    "שטח חלקה",
    'תב"ע',
    "בעלי עניין",
    "מספר מסמכים",
    "אופן איתור",
    "קישור לתיק",
    SAMPLE_COLUMN,
]

# The documents corpus — one row per document, joined to the register on
# "מספר תיק" (and "מזהה פנימי", the file's numeric id, for a stable integer
# key). Only the LINKS are collected; the files themselves are not mirrored.
DOCUMENT_TABLE = "מסמכי התיקים"
DOCUMENT_COLUMNS = [
    "מספר תיק",
    "מזהה פנימי",
    "מספר מסמך",
    "שם מסמך",
    "תאריך מסמך",
    "סוג קובץ",
    "קישור למסמך",
    SAMPLE_COLUMN,
]

# Columns filled from a per-file tab rather than from the search hit. Listed so
# the docstring and the tests agree on what `tik_tabs` actually buys.
TAB_COLUMNS = {
    "teur": ("שימוש", "שטח אתר", "רחוב", "מספר בית", "שכונה", "תיאור מקום",
             "בעלי עניין"),
    "ktovet": ("רחוב", "מספר בית", "שכונה", "תיאור מקום"),
    "gush_helka": ("גוש", "מחלקה", "עד חלקה", "שטח חלקה"),
}


def sample_stamp() -> str:
    """Now, as ``2026-07-31T09:12:33Z``.

    UTC with an explicit ``Z`` rather than local time: the workers run on
    machines whose timezone is not ours to assume, and a naive local timestamp
    from one machine sorted against a naive one from another is silently wrong.
    Sortable as text, so ordering a file's samples needs no parsing."""
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fields(columns: list[str] | None = None) -> list[dict[str, str]]:
    """Everything is text on purpose: the API mixes ISO timestamps, dd/mm/yyyy
    strings, numeric ids and nulls in the same column, and coercing those to
    date/int would silently drop the empties this register is full of."""
    return [{"name": column, "type": "text"} for column in (columns or COLUMNS)]


# --------------------------------------------------------------------------
# URLs
# --------------------------------------------------------------------------

def is_ykpubdata_url(url: str) -> bool:
    """True for any ykpubdata.jerusalem.muni.il URL."""
    if not url:
        return False
    host = (urlparse(url.strip()).hostname or "").lower()
    return host in _HOSTS


def parse_ykpubdata_url(url: str) -> dict[str, str]:
    """``{"corpus": "tik"|"documents"|"all", "tik_num": …, "system_code": …}``.

    The SPA is hash-routed, so ``#/Details?TikNum=…&SystemCode=…`` puts the
    whole route in the fragment — ``urlparse().query`` is empty and the params
    have to come out of ``.fragment``. Anything that isn't a Details route
    (the search screen, the address result grid, the bare root) means the whole
    register. ``TikNum=0`` is the site's placeholder on the address grid, not a
    real file.
    """
    parsed = urlparse((url or "").strip())
    fragment = parsed.fragment or ""
    route, _, fragment_query = fragment.partition("?")
    params = parse_qs(fragment_query)
    real_query = parse_qs(parsed.query or "")
    tik_num = (params.get("TikNum") or [""])[0].strip()
    system_code = ((params.get("SystemCode") or real_query.get("SystemCode")
                    or [""])[0].strip() or SYSTEM_CODE_RISHUI)
    route = route.strip("/").lower()
    if route == "details" and tik_num and tik_num != "0":
        return {"corpus": "tik", "tik_num": tik_num, "system_code": system_code}
    # The documents index — a synthetic route: the SPA has no such page. It is
    # how a caller spells "this URL means the documents corpus". The legacy
    # ?corpus=documents spelling is still parsed so old links keep working.
    if (route == "documents"
            or (real_query.get("corpus") or [""])[0].strip().lower() == "documents"):
        return {"corpus": "documents", "tik_num": "", "system_code": system_code}
    return {"corpus": "all", "tik_num": "", "system_code": system_code}


def tik_url(tik_num: str, system_code: str) -> str:
    return (f"{SITE}/#/Details?TikNum={tik_num}"
            f"&SystemCode={system_code}&Page=BakashalInfo")


def documents_url(system_code: str = SYSTEM_CODE_RISHUI) -> str:
    """The canonical URL naming the documents corpus."""
    return f"{SITE}/#/documents?SystemCode={system_code}"


# --------------------------------------------------------------------------
# The rate-limited gateway client
# --------------------------------------------------------------------------

class _Client:
    """Paced, ban-aware client for the DB gateway.

    One shared token bucket across all threads (the edge rate-limits per IP,
    not per connection), plus a gate every thread waits on: when one request
    comes back 403, every thread stops until the ban window passes, and the
    steady-state rate is permanently reduced for the rest of the run. Without
    the gate, N threads would each independently discover the ban and keep the
    IP hot for N times as long.
    """

    def __init__(self, *, requests_per_second: float = _RATE_DEFAULT_RPS,
                 concurrency: int = _RATE_DEFAULT_CONCURRENCY):
        import httpx  # lazy — see module docstring

        self._httpx = httpx
        self._client = httpx.Client(headers=_HEADERS, timeout=_TIMEOUT,
                                    follow_redirects=True)
        self.concurrency = max(1, int(concurrency or 1))
        self._interval = 1.0 / max(_RATE_FLOOR_RPS, float(requests_per_second or
                                                          _RATE_DEFAULT_RPS))
        self._lock = threading.Lock()
        self._next_at = 0.0
        self._open = threading.Event()
        self._open.set()
        self.calls = 0
        self.bans = 0

    # -- pacing ------------------------------------------------------------
    def _wait_turn(self) -> None:
        self._open.wait()
        with self._lock:
            now = time.monotonic()
            due = max(now, self._next_at)
            self._next_at = due + self._interval
        delay = due - now
        if delay > 0:
            time.sleep(delay)

    def _handle_ban(self, attempt: int) -> None:
        """Close the gate, sleep out the ban, and slow down for good."""
        if not self._open.is_set():
            self._open.wait()  # another thread is already serving the penalty
            return
        self._open.clear()
        try:
            with self._lock:
                self.bans += 1
                self._interval = min(1.0 / _RATE_FLOOR_RPS,
                                     self._interval / _BAN_RATE_DECAY)
                interval = self._interval
            pause = _BAN_BACKOFF_SECONDS[min(attempt, len(_BAN_BACKOFF_SECONDS) - 1)]
            logger.warning(
                "ykpubdata: rate-limited by the edge (403) — pausing %ds and "
                "dropping to %.2f req/s", pause, 1.0 / interval)
            time.sleep(pause)
        finally:
            self._open.set()

    # -- calls -------------------------------------------------------------
    def call(self, proc: int, params: dict[str, Any]) -> list[dict[str, Any]]:
        """POST one stored proc. Returns [] rather than raising: a sweep of
        tens of thousands of calls must not die on one bad row, and the caller
        counts the failures instead."""
        body = {"ProcName": proc, "Cnn": CNN, "Parameters": params}
        last: Exception | None = None
        for attempt in range(_MAX_ATTEMPTS):
            self._wait_turn()
            try:
                response = self._client.post(API, json=body)
                if response.status_code in (403, 429):
                    self._handle_ban(attempt)
                    last = RuntimeError(f"HTTP {response.status_code}")
                    continue
                response.raise_for_status()
                self.calls += 1
                data = response.json()
                if isinstance(data, list):
                    return data
                # The gateway answers a no-rows proc with an envelope object on
                # some procs and a bare [] on others.
                return [data] if isinstance(data, dict) else []
            except Exception as e:  # noqa: BLE001 — see docstring
                last = e
                time.sleep(1.5 * (attempt + 1))
        logger.warning("ykpubdata: proc %s gave up after %d attempts (%s)",
                       proc, _MAX_ATTEMPTS, last)
        return []

    def search(self, system_code: str, **axis: Any) -> list[dict[str, Any]]:
        """One search. Every unused axis must be sent as ``null`` — the proc
        matches an empty string literally and returns nothing for it."""
        params = {"misparTik": None, "gush": None, "helka": None,
                  "rehovCode": None, "mispBait": None, "mezahe": None,
                  "migrash": None, "systemId": system_code}
        params.update(axis)
        return self.call(PROC_SEARCH, params)

    def map(self, fn: Callable[[Any], Any], items: Iterable[Any]) -> list[Any]:
        """Run ``fn`` over ``items`` on the client's thread pool, results in
        input order. The rate limiter, not the pool size, bounds the request
        rate.

        Materialises everything before returning, so use it only where the
        caller has nothing to report in the meantime — a chunk of the discovery
        sweep, not a phase. For anything long, use ``imap``."""
        from concurrent.futures import ThreadPoolExecutor

        items = list(items)
        if not items:
            return []
        with ThreadPoolExecutor(self.concurrency) as pool:
            return list(pool.map(fn, items))

    def imap(self, fn: Callable[[Any], Any], items: Iterable[Any]):
        """Yield ``(item, result)`` as each completes, so a long phase can
        report progress WHILE it runs.

        This exists because ``map`` cannot. Enriching ~100k files is two thirds
        of a full run — 32 hours — and building it on ``map`` meant the loop
        that reports "N/100072" only started after the last file came back. The
        phase was a black box for a day and a half: no percentage, no partial
        result, and nothing to distinguish a healthy run from a dead one except
        the heartbeat. Yielding on completion costs nothing and turns that into
        a number that moves.

        Unordered by design — the caller keys results by the ITEM it hands
        back, not by position."""
        from concurrent.futures import ThreadPoolExecutor, as_completed

        items = list(items)
        if not items:
            return
        with ThreadPoolExecutor(self.concurrency) as pool:
            futures = {pool.submit(fn, item): item for item in items}
            for future in as_completed(futures):
                yield futures[future], future.result()

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:  # noqa: BLE001
            pass


# --------------------------------------------------------------------------
# Discovery
# --------------------------------------------------------------------------

def _clean_helka(value: Any) -> int | None:
    """The parcels proc returns שומא parcels offset by 5000; the site's own
    dropdown subtracts it before searching, so we do the same."""
    try:
        helka = int(value)
    except (TypeError, ValueError):
        return None
    return helka - 5000 if helka > 5000 else helka


def _street_keys(client: _Client, system_code: str):
    """(label, keys, search_kwargs_fn, provenance_fn) for the street axis."""
    streets = [s for s in client.call(PROC_STREETS, {}) if s.get("Semel")]
    return (
        "רחובות", streets,
        lambda s: {"rehovCode": str(s["Semel"])},
        lambda s: {"אופן איתור": "רחוב", "רחוב": str(s.get("StreetName") or "")},
    )


def _taba_keys(client: _Client, system_code: str):
    tabas = [t.get("mezahe") for t in
             client.call(PROC_TABAS, {"systemCode": system_code})]
    tabas = [t for t in tabas if t]
    return (
        'תב"עות', tabas,
        lambda m: {"mezahe": str(m)},
        lambda m: {"אופן איתור": 'תב"ע', 'תב"ע': str(m)},
    )


def _gush_keys(client: _Client, system_code: str):
    """The exhaustive axis: every (גוש, חלקה) pair in the city.

    Two levels — 896 blocks, then their parcels — so building the key list
    alone is ~900 calls before the ~66k searches start.
    """
    gushim = [g.get("gush") for g in client.call(PROC_GUSHIM, {})]
    gushim = [g for g in gushim if g is not None]

    def parcels(gush):
        rows = client.call(PROC_HELKOT, {"gushId": str(gush)})
        helkot = {_clean_helka(r.get("helka")) for r in rows}
        return [(gush, h) for h in sorted(x for x in helkot if x is not None)]

    pairs = [pair for chunk in client.map(parcels, gushim) for pair in chunk]
    return (
        "חלקות", pairs,
        lambda p: {"gush": str(p[0]), "helka": str(p[1])},
        lambda p: {"אופן איתור": "גוש/חלקה", "גוש": str(p[0]), "מחלקה": str(p[1])},
    )


_AXIS_FNS = {"streets": _street_keys, "tabas": _taba_keys, "gushim": _gush_keys}

# Searches dispatched between progress reports and cap checks. Small enough
# that a capped run stops soon after it has enough, large enough that the
# thread pool isn't rebuilt constantly.
_SWEEP_CHUNK = 200


def discover_tikim(client: _Client, system_code: str, axes: Iterable[str],
                   progress, limit: int | None = None) -> dict[str, dict[str, Any]]:
    """Every תיק the requested axes can reach, keyed by file number.

    A file reachable from several axes (a street *and* a plan) is kept once;
    the first axis that found it wins, and later axes only fill in provenance
    columns the first left empty.

    ``limit`` stops the sweep early once that many files are known. Without it
    a ``max_docs``-capped run would still sweep the entire city before
    throwing all but the first N away.
    """
    files: dict[str, dict[str, Any]] = {}

    def absorb(key, rows, provenance_fn) -> None:
        stamp = sample_stamp()
        for row in rows:
            tik = str(row.get("tik_num") or "").strip()
            if not tik:
                continue
            # The search hit IS a sample of the file (number, status, status
            # date, type, essence). Stamped when the response came back, so a
            # file found in hour one of a sweep isn't dated to hour nine.
            record = files.setdefault(
                tik, {"_search": row, "_extra": {}, "_sampled_at": stamp})
            for column, value in provenance_fn(key).items():
                if value and not record["_extra"].get(column):
                    record["_extra"][column] = value

    for axis in axes:
        build = _AXIS_FNS.get(axis)
        if build is None:
            logger.warning("ykpubdata: unknown discovery axis %r — skipped", axis)
            continue
        if limit and len(files) >= limit:
            break
        label, keys, search_fn, provenance_fn = build(client, system_code)
        total = len(keys)
        progress("discovering", 0, total, f"סורק {total} {label}…")
        for start in range(0, total, _SWEEP_CHUNK):
            chunk = keys[start:start + _SWEEP_CHUNK]
            results = client.map(
                lambda k: client.search(system_code, **search_fn(k)), chunk)
            for key, rows in zip(chunk, results):
                absorb(key, rows, provenance_fn)
            progress("discovering", start + len(chunk), total,
                     f"{label}: {start + len(chunk)}/{total} — "
                     f"{len(files)} תיקים")
            if limit and len(files) >= limit:
                logger.info("ykpubdata: discovery capped at %d files", limit)
                break
    return files


# --------------------------------------------------------------------------
# Targeted discovery — the four ways a run can choose what to read
# --------------------------------------------------------------------------
# A full sweep of the city is ~66k searches plus a call per file per tab, which
# is hours. Most questions don't need it, and each of the other three is just a
# different way of arriving at a list of file numbers:
#
#   "all"     sweep the axes (discover_tikim above) — the honest full pass
#   "new"     walk each year's numbering forward from the highest one the
#             caller already holds, until the misses say the series has ended
#   "status"  re-read a list the caller supplies (e.g. the files at one status)
#   "item"    re-read one file
#
# The last three all end in search_by_numbers, so they differ only in how the
# list is produced. Measured on 2026-07-31: file numbers are issued in order
# within a year (2026/0181.00 … 2026/0200.00 were 20 consecutive hits) and the
# proc matches misparTik EXACTLY — no prefix or partial matching — which is
# precisely why "new" is a walk and not a query.

# Consecutive misses that end a year's walk. The numbering was dense in every
# range sampled, so this is slack for a gap the sampling didn't see, not a
# guess at a sparse series.
_NEW_WALK_MISSES = 25
# Hard ceiling per year, so a walk can never become an unbounded sweep if the
# frontier is wrong or a year's numbering restarts oddly.
_NEW_WALK_MAX = 3000
# The suffix a NEW file is opened with. The walk always uses this one rather
# than the frontier's, because the frontier is a lexicographic max and a file
# number's suffix is not a series: 1992/0699.03 is a later request on file 0699,
# not the 3rd file. If the highest-numbered file the caller holds happens to be a
# sub-file (…0200.03), inheriting its suffix would send the walk probing
# 2026/0201.03, 0202.03 … — numbers that mostly don't exist, so a year with new
# files in it would come back empty. Sub-files of existing files are found by
# the full sweep or by re-sampling the file itself, which is where they belong.
_NEW_WALK_SUFFIX = ".00"


def _split_key(key: str) -> tuple[str, int, str] | None:
    """``"2026/0180.00"`` → ``("2026", 180, ".00")``. None if it isn't that shape."""
    prefix, sep, rest = str(key or "").partition("/")
    if not sep or not rest:
        return None
    serial, dot, suffix = rest.partition(".")
    if not serial.isdigit():
        return None
    return prefix, int(serial), (f".{suffix}" if dot else "")


def _format_key(prefix: str, serial: int, suffix: str, width: int) -> str:
    return f"{prefix}/{serial:0{width}d}{suffix}"


def search_by_numbers(client: _Client, system_code: str, numbers: Iterable[str],
                      progress, label: str = "תיקים") -> dict[str, dict[str, Any]]:
    """Read a known list of file numbers — one exact search each.

    Files that the site no longer returns are simply absent from the result:
    that is a fact about the file, and the caller decides whether an empty
    result means "nothing to do" or "something is wrong"."""
    numbers = [str(n).strip() for n in numbers if str(n).strip()]
    files: dict[str, dict[str, Any]] = {}
    total = len(numbers)
    progress("scraping", 0, total, f"קורא {total} {label}…")
    for start in range(0, total, _SWEEP_CHUNK):
        chunk = numbers[start:start + _SWEEP_CHUNK]
        for number, hits in zip(chunk, client.map(
                lambda n: client.search(system_code, misparTik=n), chunk)):
            stamp = sample_stamp()
            if hits:
                files[number] = {"_search": hits[0], "_extra": {},
                                 "_sampled_at": stamp}
        progress("scraping", min(start + len(chunk), total), total,
                 f"{label}: {min(start + len(chunk), total)}/{total} — "
                 f"{len(files)} נמצאו")
    return files


def discover_new(client: _Client, system_code: str, frontier: dict, progress, *,
                 misses: int = _NEW_WALK_MISSES, limit: int | None = None,
                 ) -> dict[str, dict[str, Any]]:
    """Files the site has and the caller does not — by walking each year forward.

    ``frontier`` is ``{"2025": "2025/0512.00", "2026": "2026/0200.00"}``: the
    highest number the caller already holds in each series. Each series is
    walked from the next number up until ``misses`` consecutive numbers come
    back empty.

    A year absent from the frontier (the first run of a new year) is walked from
    1, so a January run isn't blind until the first file happens to be found
    some other way. Without any frontier at all this walks the current and
    previous year from 1 — a few hundred calls, against the ~66k of a sweep.
    """
    from datetime import datetime, timezone

    series: dict[str, tuple[int, str, int]] = {}   # prefix → (start, suffix, width)
    for prefix, top in (frontier or {}).items():
        parsed = _split_key(top)
        if not parsed:
            continue
        _p, serial, _suffix = parsed
        width = len(str(top).partition("/")[2].partition(".")[0]) or 4
        series[str(prefix)] = (serial + 1, _NEW_WALK_SUFFIX, width)
    this_year = datetime.now(timezone.utc).year
    for year in (this_year, this_year - 1):
        series.setdefault(str(year), (1, _NEW_WALK_SUFFIX, 4))

    files: dict[str, dict[str, Any]] = {}
    for prefix in sorted(series, reverse=True):
        start, suffix, width = series[prefix]
        progress("discovering", 0, 0,
                 f"מחפש תיקים חדשים בסדרה {prefix} מ-{start}…")
        consecutive_misses = 0
        serial = start
        while consecutive_misses < misses and serial - start < _NEW_WALK_MAX:
            # Probed in chunks so the walk still runs on the thread pool; the
            # stop condition is evaluated on the chunk's results in order, so a
            # chunk that runs past the end costs at most one chunk of calls.
            chunk = [_format_key(prefix, serial + i, suffix, width)
                     for i in range(min(_SWEEP_CHUNK, misses * 2))]
            for number, hits in zip(chunk, client.map(
                    lambda n: client.search(system_code, misparTik=n), chunk)):
                if hits:
                    files[number] = {"_search": hits[0],
                                     "_extra": {"אופן איתור": "סדרה"},
                                     "_sampled_at": sample_stamp()}
                    consecutive_misses = 0
                else:
                    consecutive_misses += 1
                    if consecutive_misses >= misses:
                        break
            serial += len(chunk)
            progress("discovering", len(files), 0,
                     f"סדרה {prefix}: נבדק עד {serial} — {len(files)} חדשים")
            if limit and len(files) >= limit:
                return files
    return files


# --------------------------------------------------------------------------
# Per-file enrichment
# --------------------------------------------------------------------------

def _documents(client: _Client, tik: str, system_code: str, *,
               permit_documents: bool = False) -> list[dict[str, Any]]:
    """The file's document list.

    מסמכי ארכיון (``PROC_ARCHIV``) is where the scans actually are: sampled
    live on 2026-07-31, 40 files from 2015 onwards carried 808 of them (up to
    62 on one file), while pre-2010 files typically carry a single
    "עדכון סטאטוס סריקה" row.

    מסמכי היתר (``PROC_HEITER``) returned **zero rows on all 90 files sampled**,
    old and modern alike, so it is off by default — it would otherwise double
    the per-file cost of the whole register for nothing. ``permit_documents``
    turns it back on for a caller that wants to check.

    Deduped on the archive URL: with both procs on, the same scan is
    occasionally filed under each, and a duplicate would double-count it in
    "מספר מסמכים".
    """
    procs = [(PROC_ARCHIV, "ארכיון")]
    if permit_documents:
        procs.append((PROC_HEITER, "היתר"))
    docs: list[dict[str, Any]] = []
    seen: set[str] = set()
    for proc, kind in procs:
        for row in client.call(proc, {"sysId": system_code, "tikNum": tik}):
            url = str(row.get("urlDoc") or "").strip()
            if not url or url in seen:
                continue
            seen.add(url)
            docs.append({
                "שם מסמך": str(row.get("documentDescr") or "").strip(),
                "תאריך מסמך": str(row.get("dateIn") or row.get("documentFullDate")
                                  or row.get("documentDate") or "").strip(),
                # docExtension is empty on most rows; the real type is only in
                # the archive response headers, so an empty cell is honest.
                "סוג קובץ": str(row.get("docExtension") or "").strip(),
                "קישור למסמך": url,
                "_kind": kind,
            })
    return docs


def _enrich(client: _Client, tik: str, system_code: str, *,
            want_documents: bool, tabs: list[str],
            permit_documents: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {"documents": [], "tabs": {}, "sampled_at": sample_stamp()}
    if want_documents:
        out["documents"] = _documents(client, tik, system_code,
                                      permit_documents=permit_documents)
    for tab in tabs:
        spec = TAB_PROCS.get(tab)
        if spec is None:
            logger.warning("ykpubdata: unknown tab %r — skipped", tab)
            continue
        proc, params_fn, _label = spec
        out["tabs"][tab] = client.call(proc, params_fn(tik, system_code))
    return out


# --------------------------------------------------------------------------
# Rows
# --------------------------------------------------------------------------

def _blank_row() -> dict[str, str]:
    return {column: "" for column in COLUMNS}


def _stakeholders(teur_row: dict[str, Any]) -> str:
    """``baaleiInyanList`` is a nested array on the description tab. Flattened
    to one readable cell — the full structure stays in the תיאור הבקשה table."""
    people = teur_row.get("baaleiInyanList") or []
    parts = []
    for person in people:
        if not isinstance(person, dict):
            continue
        name = " ".join(str(person.get(k) or "").strip()
                        for k in ("prati", "mishpaha")).strip()
        role = str(person.get("teurSugBaalInyan") or "").strip()
        if name or role:
            parts.append(f"{name} ({role})".strip() if role else name)
    return " | ".join(p for p in parts if p)


def _row_for_tik(tik: str, record: dict[str, Any], enriched: dict[str, Any],
                 system_code: str, *, documents_collected: bool = True
                 ) -> dict[str, str]:
    """ONE row per תיק, for the register table. The file's documents are a
    separate table joined on מספר תיק; only their count appears here.

    ``documents_collected`` is False when the run never asked for the
    document lists. "מספר מסמכים" then stays EMPTY rather than "0" — we did
    not look, and a zero would read as "this file has no documents".
    """
    search = record.get("_search") or {}
    base = _blank_row()
    base.update({
        "מספר תיק": tik,
        "מזהה פנימי": str(search.get("ID") or ""),
        "סטטוס": str(search.get("teurStatus") or ""),
        "קוד סטטוס": str(search.get("status_code") or ""),
        "תאריך סטטוס": str(search.get("taarih_status") or ""),
        "סוג בקשה": str(search.get("teurSugbakasha") or ""),
        "קוד סוג בקשה": str(search.get("sugbakasha_code") or ""),
        "מהות הבקשה": str(search.get("mahut_bakasha") or ""),
        "קישור לתיק": tik_url(tik, system_code),
    })
    base.update({k: v for k, v in (record.get("_extra") or {}).items() if k in base})

    tabs = enriched.get("tabs") or {}
    teur = (tabs.get("teur") or [{}])[0] if tabs.get("teur") else {}
    if teur:
        base["מהות הבקשה"] = base["מהות הבקשה"] or str(teur.get("mahutBakasha") or "")
        base["סוג בקשה"] = base["סוג בקשה"] or str(teur.get("teurSugbakashaCodeMulti") or "")
        base["שימוש"] = str(teur.get("teurShimusCodehMulti") or "")
        base["שטח אתר"] = str(teur.get("shetahAtar") or "")
        base["רחוב"] = base["רחוב"] or str(teur.get("shemRehov") or "")
        base["מספר בית"] = base["מספר בית"] or str(teur.get("misparBait") or "")
        base["שכונה"] = str(teur.get("shemSchuna") or "")
        base["תיאור מקום"] = str(teur.get("teurMakom") or "")
        base["בעלי עניין"] = _stakeholders(teur)
    address = (tabs.get("ktovet") or [{}])[0] if tabs.get("ktovet") else {}
    if address:
        base["רחוב"] = base["רחוב"] or str(address.get("rehovName") or "")
        base["מספר בית"] = base["מספר בית"] or str(address.get("mispBait") or "")
        base["שכונה"] = base["שכונה"] or str(address.get("schunaName") or "")
        base["תיאור מקום"] = base["תיאור מקום"] or str(address.get("teurMakom") or "")
    parcel = (tabs.get("gush_helka") or [{}])[0] if tabs.get("gush_helka") else {}
    if parcel:
        base["גוש"] = base["גוש"] or str(parcel.get("gush") or "")
        base["מחלקה"] = base["מחלקה"] or str(parcel.get("miHelka") or "")
        base["עד חלקה"] = str(parcel.get("adHelka") or "")
        base["שטח חלקה"] = str(parcel.get("shetahHelka") or "")

    documents = enriched.get("documents") or []
    base["מספר מסמכים"] = str(len(documents)) if documents_collected else ""
    # The enrichment is the LAST time this file was touched, so it is the
    # honest sample time; a file that was only searched keeps the search's.
    base[SAMPLE_COLUMN] = (enriched.get("sampled_at")
                           or record.get("_sampled_at") or sample_stamp())
    return base


def _document_rows(ordered: list[str], files: dict[str, dict[str, Any]],
                   per_tik: dict[str, dict[str, Any]]) -> list[dict[str, str]]:
    """The documents table: one row per document, carrying the keys that join
    it back to its file. Ordered by file, then by the archive's own order, so
    "מספר מסמך" is stable for a given scrape."""
    rows: list[dict[str, str]] = []
    for tik in ordered:
        internal_id = str(((files.get(tik) or {}).get("_search") or {}).get("ID") or "")
        enriched = per_tik.get(tik) or {}
        documents = enriched.get("documents") or []
        # A document row is a sample of its FILE's document list, so it carries
        # the file's sample time: a scan appearing between two readings is
        # visible as a row that only exists from the later one onwards.
        stamp = (enriched.get("sampled_at")
                 or ((files.get(tik) or {}).get("_sampled_at")) or sample_stamp())
        for index, doc in enumerate(documents, start=1):
            rows.append({
                "מספר תיק": tik,
                "מזהה פנימי": internal_id,
                "מספר מסמך": str(index),
                "שם מסמך": doc["שם מסמך"],
                "תאריך מסמך": doc["תאריך מסמך"],
                "סוג קובץ": doc["סוג קובץ"],
                "קישור למסמך": doc["קישור למסמך"],
                SAMPLE_COLUMN: stamp,
            })
    return rows


def _extra_tables(per_tik: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """One table per enabled tab, raw as the API returns it.

    Only emitted for a single-file scrape, where each tab is a handful of rows.
    The tab LABELS in ``TAB_PROCS`` are the table names a consumer stores them
    under, so they are a wire contract: renaming one strands whatever the old
    name accumulated.
    """
    by_tab: dict[str, list[dict[str, Any]]] = {}
    for tik, enriched in per_tik.items():
        stamp = enriched.get("sampled_at") or sample_stamp()
        for tab, rows in (enriched.get("tabs") or {}).items():
            bucket = by_tab.setdefault(tab, [])
            for row in rows or []:
                if not isinstance(row, dict):
                    continue
                # Same stamp as the file's row, so a tab's rows can be lined up
                # with the reading of the file they came from.
                flat = {"מספר תיק": tik, SAMPLE_COLUMN: stamp}
                for key, value in row.items():
                    flat[key] = (json.dumps(value, ensure_ascii=False)
                                 if isinstance(value, (list, dict))
                                 else ("" if value is None else str(value)))
                bucket.append(flat)
    tables = []
    for tab, rows in by_tab.items():
        if not rows:
            continue
        columns: list[str] = []
        for row in rows:
            for key in row:
                if key not in columns:
                    columns.append(key)
        tables.append({"name": TAB_PROCS[tab][2], "columns": columns, "rows": rows})
    return tables


def _attachments(ordered: list[str],
                 per_tik: dict[str, dict[str, Any]]) -> list[FileAttachment]:
    """One attachment per document, indexed to its FILE's row.

    Only built when the caller passes ``download_files``. A row owns zero, one
    or several documents, so ``item_index`` is the row — never the attachment's
    position in this list. The archive URL carries
    no filename and ``docExtension`` is usually empty, so the name is the
    document description and the real type is settled from the response
    headers at download time.
    """
    attachments = []
    for row_index, tik in enumerate(ordered):
        documents = (per_tik.get(tik) or {}).get("documents") or []
        for doc_index, doc in enumerate(documents, start=1):
            url = doc.get("קישור למסמך") or ""
            if not url:
                continue
            name = (doc.get("שם מסמך") or "מסמך").strip() or "מסמך"
            extension = (doc.get("סוג קובץ") or "").strip().lstrip(".")
            filename = f"{tik.replace('/', '-')}_{doc_index}_{name}"
            if extension:
                filename = f"{filename}.{extension}"
            attachments.append(FileAttachment(
                local_path=None, original_filename=filename, source_url=url,
                item_index=row_index))
    return attachments


# --------------------------------------------------------------------------
# The download session (phase 2 — files are not mirrored by default)
# --------------------------------------------------------------------------

class YkpubdataDownloadSession:
    """Session for ``jerarchivews.jerusalem.muni.il``.

    That host is specific about headers: it **404s without a ``Referer``** and
    **403s whenever an ``Origin`` header is present**. httpx sends neither by
    default, so setting the Referer and nothing else is exactly right — but it
    is the reason a shared/default session can't be used here.

    Exposes ``download_file(url)``, ``make_thread_downloader()`` and
    ``close()``. The thread variant hands out a client per thread because httpx
    clients are not safe to share across them.
    """

    def __init__(self):
        import httpx

        self._httpx = httpx
        self._headers = {"User-Agent": _UA, "Referer": SITE + "/"}
        self._client = self._new_client()

    def _new_client(self):
        return self._httpx.Client(headers=self._headers, follow_redirects=True,
                                  timeout=_TIMEOUT)

    @staticmethod
    def _get(client, url: str, retries: int = 3):
        last = None
        for attempt in range(retries):
            try:
                response = client.get(url)
                if 400 <= response.status_code < 500:
                    response.raise_for_status()
                response.raise_for_status()
                return response
            except Exception as e:  # noqa: BLE001
                status = getattr(getattr(e, "response", None), "status_code", None)
                if status is not None and 400 <= status < 500:
                    raise  # a pulled document is deterministic
                last = e
                time.sleep(1 + attempt)
        raise last or RuntimeError(f"download failed: {url}")

    def download_file(self, url: str, retries: int = 3):
        return self._get(self._client, url, retries)

    def make_thread_downloader(self):
        client = self._new_client()
        return lambda url: self._get(client, url, 3)

    def close(self):
        try:
            self._client.close()
        except Exception:  # noqa: BLE001
            pass


def make_download_session() -> YkpubdataDownloadSession:
    return YkpubdataDownloadSession()


# --------------------------------------------------------------------------
# The scrape
# --------------------------------------------------------------------------

def _collector_name(corpus: str, tik_num: str) -> str:
    if corpus == "tik":
        return f"ykpubdata-{tik_num.replace('/', '-')}"
    if corpus == "documents":
        return "ykpubdata-documents"
    return "ykpubdata-rishui"

def scrape_ykpubdata(
    *,
    corpus: str = "all",
    tik_num: str = "",
    system_code: str = SYSTEM_CODE_RISHUI,
    discovery: Iterable[str] | None = None,
    enrich_documents: bool = True,
    permit_documents: bool = False,
    tik_tabs: Iterable[str] | None = None,
    max_docs: int | None = None,
    download_files: bool = False,
    requests_per_second: float | None = None,
    concurrency: int | None = None,
    run_mode: str = "all",
    run_item: str = "",
    run_status: str = "",
    run_targets: Iterable[str] | None = None,
    run_frontier: dict | None = None,
    progress_callback: Callable[..., None] | None = None,
) -> TabularResult:
    """Scrape one תיק (``corpus="tik"``), the register (``"all"``) or the
    documents index (``"documents"``).

    ``corpus`` is the GRAIN — what one row is. ``run_mode`` is the SCOPE — which
    files this run reads. Only the two corpus grains have a choice of scope; a
    single-file scrape is already one file:

        "all"     the full pass — sweep every discovery axis (hours)
        "new"     walk each year's numbering past ``run_frontier`` (minutes)
        "status"  re-read ``run_targets``, a list of file numbers you supply
                  (``run_status`` is carried through for labelling only)
        "item"    re-read ``run_item``, one file

    Every mode produces the same rows in the same shape; they differ only in
    which files they read. A targeted run therefore APPENDS a fresh sample of
    the files it touched — it never replaces or contradicts what is stored for
    the ones it didn't."""
    def progress(phase: str, current: int, total: int, message: str) -> None:
        if progress_callback:
            try:
                progress_callback(phase=phase, current=current, total=total,
                                  message=message)
            except Exception:  # noqa: BLE001 — progress must never break a scrape
                logger.debug("ykpubdata progress callback failed", exc_info=True)

    system_code = str(system_code or SYSTEM_CODE_RISHUI)
    documents_corpus = corpus == "documents"
    if documents_corpus:
        # This dataset IS the documents index. The register's own columns are
        # a different dataset, so none of the per-file tabs are worth paying
        # for here — and the document list is not optional.
        enrich_documents = True
        tik_tabs = []
    tabs = [t for t in (tik_tabs or []) if t]
    # A single-file dataset has nothing to target — it IS one file — so its runs
    # are always the whole thing, whatever mode a caller passes.
    mode = "all" if corpus == "tik" else str(run_mode or "all").strip().lower()
    # The columns an early return must describe: an empty result still has to
    # carry this corpus's schema, or the worker can't tell a documents dataset's
    # empty run from a register's.
    columns_for = DOCUMENT_COLUMNS if documents_corpus else COLUMNS
    client = _Client(requests_per_second=requests_per_second or _RATE_DEFAULT_RPS,
                     concurrency=concurrency or _RATE_DEFAULT_CONCURRENCY)
    warning = None
    try:
        if corpus == "tik":
            if not tik_num:
                return TabularResult(
                    rows=[], fields=_fields(), collector_name="ykpubdata",
                    warning="לא נמסר מספר תיק — כתובת התיק חייבת לכלול TikNum.")
            progress("scraping", 0, 1, f"טוען את תיק {tik_num}…")
            hits = client.search(system_code, misparTik=tik_num)
            files = {tik_num: {"_search": hits[0] if hits else {}, "_extra": {},
                               "_sampled_at": sample_stamp()}}
            if not hits:
                warning = (f"התיק {tik_num} לא נמצא בחיפוש של האתר — ייתכן שהוסר "
                           "או שמספר התיק שגוי.")
        elif mode == "item":
            number = str(run_item or "").strip()
            if not number:
                return TabularResult(
                    rows=[], fields=_fields(columns_for), collector_name="ykpubdata",
                    warning="ריצה ממוקדת לתיק בודד ללא מספר תיק.")
            files = search_by_numbers(client, system_code, [number], progress,
                                      label="תיק")
            if not files:
                # Not an error condition to fail the run on: a file can be
                # pulled at the source. Say so instead of publishing nothing
                # silently.
                return TabularResult(
                    rows=[], fields=_fields(columns_for), collector_name="ykpubdata",
                    warning=f"התיק {number} לא נמצא באתר — ייתכן שהוסר או שהמספר שגוי.")
        elif mode == "status":
            targets = [str(t).strip() for t in (run_targets or []) if str(t).strip()]
            if not targets:
                # The list is the caller's instruction. An empty one means the
                # caller's own lookup found nothing or failed — and re-sweeping
                # the whole city instead would be the opposite of what was
                # asked, for ten hours.
                return TabularResult(
                    rows=[], fields=_fields(columns_for), collector_name="ykpubdata",
                    warning=(f"לא התקבלה רשימת תיקים לדגימה בסטטוס "
                             f"{run_status or '(לא צוין)'} — הריצה בוטלה."))
            files = search_by_numbers(client, system_code, targets, progress,
                                      label=f"תיקים בסטטוס {run_status}".strip())
            if not files:
                return TabularResult(
                    rows=[], fields=_fields(columns_for), collector_name="ykpubdata",
                    warning=(f"אף אחד מ-{len(targets)} התיקים שנשלחו לא נמצא באתר "
                             "— ייתכן שממשק החיפוש השתנה."))
        elif mode == "new":
            files = discover_new(client, system_code, run_frontier or {}, progress,
                                 limit=int(max_docs) if max_docs else None)
            if not files:
                # A run that finds nothing new is the NORMAL outcome here, and
                # an empty result with a warning is how the worker reports "no
                # new items" without publishing an empty version.
                return TabularResult(
                    rows=[], fields=_fields(columns_for), collector_name="ykpubdata",
                    warning="לא נמצאו תיקים חדשים באתר מעבר למה שכבר במאגר.")
        else:
            axes = [a for a in (discovery or ("gushim", "tabas")) if a in _AXIS_FNS]
            if not axes:
                axes = ["gushim"]
            files = discover_tikim(client, system_code, axes, progress,
                                   limit=int(max_docs) if max_docs else None)
            if not files:
                return TabularResult(
                    rows=[], fields=_fields(columns_for), collector_name="ykpubdata",
                    warning="לא נמצאו תיקים — ייתכן שממשק החיפוש של האתר השתנה.")

        ordered = sorted(files)
        # max_docs bounds DISCOVERY — a sample of a corpus nobody has counted.
        # It must not truncate a run whose targets were named: a "the 320 files
        # at status X" run that quietly read 50 of them would publish under a
        # label that says otherwise, and there would be nothing in the data to
        # show it. The discovery modes keep the cap (that is what it is for).
        if max_docs and mode in ("all", "new"):
            ordered = ordered[: max(1, int(max_docs))]

        per_tik: dict[str, dict[str, Any]] = {}
        if enrich_documents or tabs:
            per_file_calls = (int(enrich_documents) + int(enrich_documents and
                                                          permit_documents)
                              + len(tabs))
            progress("scraping", 0, len(ordered),
                     f"מעשיר {len(ordered)} תיקים ({per_file_calls} קריאות לתיק)…")
            done = 0
            # imap, not map: this phase is two thirds of a full run, and on map
            # the counter below only started after the LAST file came back — so
            # a 32-hour phase reported nothing at all. Results arrive as they
            # complete and are keyed by the file they belong to, not by
            # position, so unordered completion changes nothing downstream.
            for tik, enriched in client.imap(
                    lambda t: _enrich(client, t, system_code,
                                      want_documents=enrich_documents, tabs=tabs,
                                      permit_documents=permit_documents),
                    ordered):
                per_tik[tik] = enriched
                done += 1
                if done % 100 == 0 or done == len(ordered):
                    progress("scraping", done, len(ordered),
                             f"תיקים: {done}/{len(ordered)}")
        else:
            per_tik = {tik: {"documents": [], "tabs": {}} for tik in ordered}

        document_rows = _document_rows(ordered, files, per_tik)
        attachments = _attachments(ordered, per_tik) if download_files else []

        tables: list[dict[str, Any]] = []
        if documents_corpus:
            # THIS dataset is the documents index — the rows are the documents
            # themselves, so there is nothing to ride along.
            rows, columns = document_rows, DOCUMENT_COLUMNS
            if not rows:
                warning = warning or (
                    "לא נמצאו מסמכים לתיקים שנסרקו — ייתכן שממשק הארכיון של "
                    "האתר השתנה.")
        else:
            rows, columns = [
                _row_for_tik(tik, files[tik], per_tik.get(tik, {}), system_code,
                             documents_collected=enrich_documents)
                for tik in ordered
            ], COLUMNS
            # A single file carries its documents and its tabs as ride-along
            # tables. The whole register does not: those tabs across ~90k files
            # would be a ~90k-row table each, and the register's documents are
            # a corpus of their own (corpus="documents") that a caller can ask
            # for when it wants them.
            if corpus == "tik":
                if document_rows:
                    tables.append({"name": DOCUMENT_TABLE,
                                   "columns": DOCUMENT_COLUMNS,
                                   "rows": document_rows})
                if tabs:
                    tables.extend(_extra_tables(per_tik))

        if client.bans:
            note = (f"האתר הגביל את קצב הפניות {client.bans} פעמים במהלך הריצה; "
                    "הסריקה הואטה בהתאם.")
            warning = f"{warning} {note}" if warning else note
        logger.info("ykpubdata done (%s/%s): %d files, %d document rows, %d rows, "
                    "%d API calls, %d bans", corpus, mode, len(ordered),
                    len(document_rows), len(rows), client.calls, client.bans)
        # The mode is in the message because a 12-row result from a 90k-file
        # register is alarming unless it says it was a targeted sample.
        scope = "" if mode == "all" else f" (דגימה ממוקדת: {mode})"
        progress("complete", len(rows), len(rows),
                 (f"נאספו {len(rows)} מסמכים מתוך {len(ordered)} תיקים{scope}"
                  if documents_corpus
                  else f"נאספו {len(ordered)} תיקים{scope}"))
        return TabularResult(
            rows=rows,
            fields=_fields(columns),
            attachments=attachments,
            tables=tables,
            collector_name=_collector_name(corpus, tik_num),
            warning=warning,
            # What the run cost and how hard the edge pushed back. A caller
            # pacing repeated runs needs this more than it needs the rows.
            stats={"corpus": corpus, "mode": mode, "files": len(ordered),
                   "rows": len(rows), "document_rows": len(document_rows),
                   "api_calls": client.calls, "rate_limit_hits": client.bans},
        )
    finally:
        client.close()
