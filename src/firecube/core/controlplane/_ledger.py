# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The numbered ledger of a product, the attempt markers of its runs, and the run lifecycle.

Layout `ledger-v1` under `.firecube/`. `schema.json` names it. Entry `n` is
`ledger/<n div 1000, 8 digits>/<n, 20 digits>.json`, taken by create-if-absent, so one
listing of a shard returns at most 1,000 names. Each attempt of a run has one flat marker
`attempts/<escaped run id>~<attempt>.json` holding `{run_id, attempt, hb, seen, op, tomb}`,
and `done`, the own entry's number, when the attempt's `run.json` lags behind it.

The first steps of an attempt: `schema.json`, its marker, `run.json` by compare-and-swap,
then its segments `events-<attempt>-<NNNNN>.jsonl`, each created if absent. The last steps:
the ledger entry, `run.json`, marker removal; the caller then releases the claims. The entry
that takes effect, not `run.json`, says that a run completed. It records the length and
sha256 of each segment its writer created, and readers check them.

A completion writes `seen` and `op` into its marker by compare-and-swap, refuses a
tombstone, creates its entry at the next free number, and reads back the entries from
`seen + 1` to its own. The first terminal entry of an attempt wins, so an abandon numbered
first makes the completion void. An abandon tombstones the marker of exactly one attempt,
then numbers `abandon:<attempt>` and reads back whether a completion came first. The
token of `LEGACY_ATTEMPT`, which every upgraded run shares, is `abandon:<attempt>:<run id>`.

The marker heartbeat thread renews `hb` every 30 s by compare-and-swap. A refused renewal is
read back, and only a tombstone tells the attempt it is abandoned. A marker is stale 120 s
after its `hb`. Only the attempt itself or the stale sweep removes a marker.

An entry that depends on earlier state carries an `EntryPlan`: the ledger head its view was
read at, and its footprint. Before its create, and after a create that another entry took,
the writer reads every entry from `base + 1` on; one whose footprint meets the plan's makes
the writer plan again, at most `REPLAN_LIMIT` times.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
import secrets
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Final, cast
from urllib.parse import quote, unquote

from firecube.core.controlplane._checkpoint import Hint, read_hint
from firecube.core.controlplane._run_state import (
    LEDGER_WINDOW,
    LedgerEntry,
    LedgerKind,
    RunRecord,
    RunState,
    SegmentDigest,
    classify_run_json,
    first_terminal_entries,
    is_terminal_status,
    parse_ledger_entry,
)
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.controlplane.types import (
    ATTEMPTS_DIRNAME,
    EVENT_RECORD_REPLACED,
    EVENT_REPLACEMENT_COMMITTED,
    LAYOUT_SCHEMA_VERSION,
    LEDGER_DIRNAME,
    LEDGER_LAYOUT,
    RUNS_DIRNAME,
    SCHEMA_FILENAME,
    ChunkEvent,
    CommitOutcomeUnknownError,
    RunAlreadyTerminalError,
)
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError, Message
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.filesystem.protocol import CompareDelete, ConditionalWrite, PreconditionFailed
from firecube.core.storage.uri import StorageUri

_log = logging.getLogger(__name__)

SHARD_SIZE: Final = 1000
"""The number of entries in one ledger shard."""
ATTEMPT_HEARTBEAT_S: Final = 30.0
"""How often the marker heartbeat thread renews `hb`."""
ATTEMPT_STALE_S: Final = 120.0
"""A marker whose `hb` is older than this is stale."""
REPLAN_LIMIT: Final = 8
"""How often a state-dependent entry is planned again before its commit gives up."""
REPLACES_INDEX_RANGES: Final = "replaces_index_ranges"
"""Span meta key: the whole slot ranges of the earlier spans of its group the run replaces or trims."""
_UNKNOWN_OUTCOME_RETRIES: Final = 5
_CAS_RETRIES: Final = 8
_SHARD_NAME = re.compile(r"^\d{8}$")
_ENTRY_NAME = re.compile(r"^(\d{20})\.json$")
_OLD_SEGMENT_NAME = re.compile(r"events-\d{5}\.jsonl")


# --- layout ---------------------------------------------------------------------------------------


class LayoutMode(StrEnum):
    """How a store's control plane is laid out, as `schema.json` and `runs/` tell."""

    LEDGER = "ledger"
    LEGACY = "legacy"
    FRESH = "fresh"
    UNKNOWN = "unknown"


LEGACY_ATTEMPT: Final = "f" * 32
"""The attempt of the marker the upgrade writes for a run of the old layout left open.

Its segments sort after the run's old `events-<NNNNN>.jsonl` ones, as they were written after.
"""
LEGACY_SCHEMA_VERSION: Final = "v2"
"""The `schema_version` of `schema.json` in a store written before the ledger."""
LEGACY_LAYOUT: Final = "chunkmanager-v2"
"""The `layout` of `schema.json` in a store written before the ledger."""


def read_layout(fs: StorageFilesystemFull, control: StorageUri) -> LayoutMode:
    """Tell the layout `schema.json` of the control root names; one read, no write.

    A reader answers a store of the old, a fresh or an unknown layout as one written before
    the ledger; `writer_layout` tells a writer which it is.
    """
    try:
        raw = fs.read_bytes(control.join(SCHEMA_FILENAME))
    except FileNotFoundError:
        return LayoutMode.FRESH
    return layout_of(raw)


def writer_layout(fs: StorageFilesystemFull, control: StorageUri) -> LayoutMode:
    """Tell the layout a writer meets, writing nothing.

    Without `schema.json`, a store whose `runs/` lists a name was written before the ledger,
    and one without is fresh. A driver without conditional writes keeps the old layout.
    """
    mode = read_layout(fs, control)
    if mode is not LayoutMode.FRESH:
        return mode
    if ConditionalWrite not in fs.capabilities() or lists_a_run(fs, control):
        return LayoutMode.LEGACY
    return LayoutMode.FRESH


def open_layout_for_writing(fs: StorageFilesystemFull, control: StorageUri) -> LayoutMode:
    """Return the layout a writer meets, creating `schema.json` v3 on a fresh store.

    The create is create-if-absent and comes before any marker or run directory; a refused
    create reads `schema.json` back.
    """
    mode = writer_layout(fs, control)
    if mode is not LayoutMode.FRESH:
        return mode
    uri = control.join(SCHEMA_FILENAME)
    try:
        _conditional(fs).create_if_absent(uri, ledger_schema_bytes())
    except FileExistsError:
        return layout_of(fs.read_bytes(uri))
    return LayoutMode.LEDGER


def ledger_schema_bytes() -> bytes:
    """Return the bytes of `schema.json` that name the layout `ledger-v1`."""
    document = {
        "schema_version": LAYOUT_SCHEMA_VERSION,
        "layout": LEDGER_LAYOUT,
        "created_at": time.time(),
    }
    return json.dumps(document).encode("utf-8")


def _schema_document(raw: bytes) -> dict[str, Any] | None:
    try:
        document = json.loads(bytes(raw).decode("utf-8"))
    except (ValueError, TypeError):
        return None
    return document if isinstance(document, dict) else None


def layout_of(raw: bytes) -> LayoutMode:
    """Tell the layout the bytes of a `schema.json` name.

    `v3` with `ledger-v1` is the ledger. `v2`, with no layout or `chunkmanager-v2`, is a store
    written before it, and so is a document that names neither a version nor a layout: no
    release before the ledger read `schema.json`. Anything else is UNKNOWN.
    """
    document = _schema_document(raw)
    if document is None:
        return LayoutMode.UNKNOWN
    version, layout = document.get("schema_version"), document.get("layout")
    if version == LAYOUT_SCHEMA_VERSION and layout == LEDGER_LAYOUT:
        return LayoutMode.LEDGER
    if version == LEGACY_SCHEMA_VERSION and layout in (None, LEGACY_LAYOUT):
        return LayoutMode.LEGACY
    if version is None and layout is None:
        return LayoutMode.LEGACY
    return LayoutMode.UNKNOWN


def describe_layout(raw: bytes) -> str:
    """Name the layout and version the bytes of a `schema.json` record, for a refusal."""
    document = _schema_document(raw)
    if document is None:
        return "bytes that are not a JSON object"
    return f"layout {document.get('layout')!r}, schema version {document.get('schema_version')!r}"


def lists_a_run(fs: StorageFilesystemFull, control: StorageUri) -> bool:
    """Tell whether one fresh listing of `runs/` names anything; an absent `runs/` names nothing."""
    try:
        return bool(_listing(fs, control.join(RUNS_DIRNAME)))
    except FileNotFoundError:
        return False


# --- names ----------------------------------------------------------------------------------------


def escape_run_id(run_id: str) -> str:
    """Return `run_id` as one path segment: percent-encoded, `~` included."""
    return quote(run_id, safe="").replace("~", "%7E")


def marker_name(run_id: str, attempt: str) -> str:
    """Return the flat file name of the marker of attempt `attempt` of run `run_id`."""
    return f"{escape_run_id(run_id)}~{attempt}.json"


def parse_marker_name(name: str) -> tuple[str, str] | None:
    """Return `(run_id, attempt)` that a marker file name names, or None for another name."""
    if not name.endswith(".json"):
        return None
    escaped, tilde, attempt = name[: -len(".json")].rpartition("~")
    if not tilde or not escaped or not attempt:
        return None
    return unquote(escaped), attempt


def marker_uri(control: StorageUri, run_id: str, attempt: str) -> StorageUri:
    """Return the marker of attempt `attempt` of run `run_id` below the control root."""
    return control.join(ATTEMPTS_DIRNAME, marker_name(run_id, attempt))


def entry_uri(control: StorageUri, n: int) -> StorageUri:
    """Return ledger entry `n` below the control root."""
    return control.join(LEDGER_DIRNAME, f"{n // SHARD_SIZE:08d}", f"{n:020d}.json")


def new_attempt_id() -> str:
    """Return a fresh attempt id of 32 hex digits; ids of one host sort by creation time."""
    return f"{time.time_ns():016x}{secrets.token_hex(8)}"


def run_dir_key(run_id: str) -> str:
    """Return the run directory of `run_id` relative to `.firecube/`."""
    return f"{RUNS_DIRNAME}/{run_id}"


# --- storage helpers ------------------------------------------------------------------------------


def _conditional(fs: StorageFilesystemFull) -> ConditionalWrite:
    return cast(ConditionalWrite, fs)


def _encode(document: Mapping[str, Any]) -> bytes:
    return json.dumps(document, separators=(",", ":"), sort_keys=True).encode("utf-8")


def _listing(fs: StorageFilesystemFull, uri: StorageUri) -> list[str]:
    """Return the last path segment of each name one fresh listing of `uri` returns."""
    names = cast(Any, fs).ls(uri, detail=False, refresh=True)
    found: list[str] = []
    for item in names:
        name = item.get("name") if isinstance(item, dict) else item
        raw = name.path if isinstance(name, StorageUri) else str(name or "")
        found.append(raw.rstrip("/").rsplit("/", 1)[-1])
    return found


@dataclass(frozen=True, slots=True)
class RunRecordSnapshot:
    """One read of a `run.json`: its judged record and the validator of those bytes."""

    record: RunRecord
    validator: str

    @property
    def attempt(self) -> str | None:
        """The attempt the record names, or None for a damaged record or one without."""
        payload = self.record.payload
        found = payload.get("attempt") if payload is not None else None
        return found if isinstance(found, str) and not self.record.is_damaged else None


def read_run_record(
    fs: StorageFilesystemFull, run_meta: StorageUri, run_id: str
) -> RunRecordSnapshot | None:
    """Read `run.json` once with its validator; None when it is absent."""
    try:
        raw, validator = _conditional(fs).read_snapshot(run_meta)
    except FileNotFoundError:
        return None
    judged = classify_run_json(raw, run_id=run_id, has_segments=True, run_json_mtime=lambda: None)
    assert judged is not None  # a record with bytes is a run
    return RunRecordSnapshot(record=judged, validator=validator)


def rewrite_attempt_record(
    fs: StorageFilesystemFull,
    run_meta: StorageUri,
    *,
    run_id: str,
    attempt: str,
    change: Callable[[dict[str, Any]], dict[str, Any] | None],
) -> bool:
    """Rewrite `run.json` by compare-and-swap while it names `attempt`; return whether it did.

    `change` gets the stored payload and returns the new one, or None to leave it.
    """
    for _ in range(_CAS_RETRIES):
        found = read_run_record(fs, run_meta, run_id)
        if found is None or found.attempt != attempt or found.record.payload is None:
            return False
        updated = change(dict(found.record.payload))
        if updated is None:
            return False
        try:
            _conditional(fs).compare_replace(run_meta, found.validator, _encode(updated))
        except PreconditionFailed:
            continue
        return True
    return False


def attempt_record_change(
    state: RunState, *, ledger_number: int | None, error: str | None = None, again: bool = False
) -> Callable[[dict[str, Any]], dict[str, Any] | None]:
    """Return a `change` for `rewrite_attempt_record` that records `state`.

    A record that is terminal already is left, unless `again` asks to write it once more.
    """

    def change(payload: dict[str, Any]) -> dict[str, Any] | None:
        if is_terminal_status(payload.get("status")) and not again:
            return None
        now = time.time()
        payload.update(status=state.value, updated_at=now, completed_at=now)
        if ledger_number is not None:
            payload["ledger_number"] = ledger_number
        if error:
            payload["error"] = error
        return payload

    return change


# --- attempt markers ------------------------------------------------------------------------------


class MarkerOutcome(StrEnum):
    """What a compare-and-swap of the own marker found."""

    WRITTEN = "written"
    TOMB = "tomb"
    GONE = "gone"


@dataclass(frozen=True, slots=True)
class MarkerView:
    """One attempt marker as a reader found it.

    Attributes:
        run_id: The run the marker names.
        attempt: The attempt the marker names.
        uri: The marker's key.
        document: The stored document, or None when it could not be read or parsed.
        validator: The validator of that document, or None.
    """

    run_id: str
    attempt: str
    uri: StorageUri
    document: Mapping[str, Any] | None
    validator: str | None

    @property
    def tomb(self) -> bool:
        """True when the marker is a tombstone."""
        return bool(self.document and self.document.get("tomb"))

    @property
    def heartbeat(self) -> float:
        """The marker's `hb` in epoch seconds; 0.0 when it records none."""
        hb = self.document.get("hb") if self.document else None
        return float(hb) if isinstance(hb, int | float) and not isinstance(hb, bool) else 0.0

    @property
    def op(self) -> str | None:
        """The token of the entry the attempt numbers, or None before it tries."""
        op = self.document.get("op") if self.document else None
        return op if isinstance(op, str) and op else None

    @property
    def seen(self) -> int | None:
        """The ledger head the attempt saw before it numbered its entry, or None."""
        seen = self.document.get("seen") if self.document else None
        return seen if isinstance(seen, int) and not isinstance(seen, bool) else None

    def stale(self, now: float | None = None) -> bool:
        """True when `hb` is older than `ATTEMPT_STALE_S`."""
        return (time.time() if now is None else now) - self.heartbeat > ATTEMPT_STALE_S


def read_marker(fs: StorageFilesystemFull, uri: StorageUri) -> tuple[dict[str, Any], str] | None:
    """Read one marker with its validator; None when it is absent.

    Raises:
        ControlPlaneCorruptionError: The marker's bytes are not a JSON object.
    """
    try:
        raw, validator = _conditional(fs).read_snapshot(uri)
    except FileNotFoundError:
        return None
    try:
        document = json.loads(raw.decode("utf-8"))
    except ValueError as exc:
        raise ControlPlaneCorruptionError(f"Attempt marker {uri.to_str()} is damaged") from exc
    if not isinstance(document, dict):
        raise ControlPlaneCorruptionError(f"Attempt marker {uri.to_str()} is not a JSON object")
    return document, validator


def list_markers(fs: StorageFilesystemFull, control: StorageUri) -> list[tuple[str, str]]:
    """Return `(run_id, attempt)` of each marker one fresh listing of `attempts/` names.

    An absent directory lists no marker; any other listing error raises.
    """
    try:
        names = _listing(fs, control.join(ATTEMPTS_DIRNAME))
    except FileNotFoundError:
        return []
    return sorted(found for name in names if (found := parse_marker_name(name)) is not None)


def view_markers(fs: StorageFilesystemFull, control: StorageUri) -> list[MarkerView]:
    """List the markers and read each; an unreadable one keeps no document."""
    views: list[MarkerView] = []
    for run_id, attempt in list_markers(fs, control):
        uri = marker_uri(control, run_id, attempt)
        try:
            found = read_marker(fs, uri)
        except ControlPlaneCorruptionError:
            views.append(MarkerView(run_id, attempt, uri, None, None))
            continue
        if found is not None:
            views.append(MarkerView(run_id, attempt, uri, found[0], found[1]))
    return views


class AttemptMarker:
    """The marker of one attempt, as the attempt's own process writes it.

    One lock orders the heartbeat thread's renewals and the attempt's own writes, so every
    compare-and-swap starts from the generation this process wrote last.
    """

    def __init__(self, fs: StorageFilesystemFull, control: StorageUri, run_id: str, attempt: str):
        self._fs = fs
        self.run_id = run_id
        self.attempt = attempt
        self.uri = marker_uri(control, run_id, attempt)
        self._lock = threading.Lock()
        self._document: dict[str, Any] | None = None
        self._validator: str | None = None
        self._closed = False

    def create(self) -> None:
        """Create the marker, `hb` now; an existing marker of this attempt raises."""
        document = {
            "run_id": self.run_id,
            "attempt": self.attempt,
            "hb": time.time(),
            "seen": None,
            "op": None,
            "tomb": False,
        }
        with self._lock:
            self._validator = _conditional(self._fs).create_if_absent(self.uri, _encode(document))
            self._document = document

    def update(self, **changes: Any) -> MarkerOutcome:
        """Write `changes` by compare-and-swap; a refusal is read back and tried again.

        Returns TOMB when the read-back shows a tombstone and GONE when the marker is gone or
        this process removed it; nothing is written then.
        """
        with self._lock:
            if self._closed:
                return MarkerOutcome.GONE
            for _ in range(_CAS_RETRIES):
                unknown = self._document is None or self._validator is None
                if unknown and not self._load():
                    return MarkerOutcome.GONE
                assert self._document is not None and self._validator is not None
                if self._document.get("tomb"):
                    return MarkerOutcome.TOMB
                document = {**self._document, **changes}
                try:
                    validator = _conditional(self._fs).compare_replace(
                        self.uri, self._validator, _encode(document)
                    )
                except PreconditionFailed:
                    self._document = self._validator = None
                    continue
                except Exception:
                    # The outcome is unknown: a marker that holds the attempted values was written.
                    landed = self._read_landed(changes)
                    if landed is None:
                        raise
                    document, validator = landed
                self._document, self._validator = document, validator
                return MarkerOutcome.WRITTEN
            raise ManifestError(
                f"Attempt marker {self.uri.to_str()} kept changing under its writer"
            )

    def _read_landed(self, changes: dict[str, Any]) -> tuple[dict[str, Any], str] | None:
        """Read the marker once; return it with its validator when it holds every value of `changes`."""
        try:
            found = read_marker(self._fs, self.uri)
        except Exception:
            return None
        if found is None or any(found[0].get(key) != value for key, value in changes.items()):
            return None
        return found

    def beat(self) -> MarkerOutcome:
        """Renew `hb` by compare-and-swap, keeping `tomb`, `seen` and `op`."""
        return self.update(hb=time.time())

    def remove(self) -> None:
        """Remove the marker as its own attempt exits; a marker already gone is no error."""
        with self._lock:
            self._closed = True
            for _ in range(_CAS_RETRIES):
                if self._validator is None and not self._load():
                    return
                assert self._validator is not None
                if CompareDelete not in self._fs.capabilities():
                    with contextlib.suppress(FileNotFoundError):
                        self._fs.rm(self.uri, recursive=False)
                    return
                try:
                    cast(CompareDelete, self._fs).compare_delete(self.uri, self._validator)
                    return
                except PreconditionFailed:
                    self._validator = None
            raise ManifestError(f"Attempt marker {self.uri.to_str()} was not removed")

    def close(self) -> None:
        """Stop writing the marker from this process; it stays where it is."""
        with self._lock:
            self._closed = True

    def check(self) -> MarkerOutcome:
        """Read the marker back: TOMB for a tombstone, GONE when it is gone, else WRITTEN."""
        with self._lock:
            if not self._load():
                return MarkerOutcome.GONE
            assert self._document is not None
            return MarkerOutcome.TOMB if self._document.get("tomb") else MarkerOutcome.WRITTEN

    @property
    def document(self) -> Mapping[str, Any] | None:
        """The document this process last wrote or read."""
        return self._document

    def _load(self) -> bool:
        found = read_marker(self._fs, self.uri)
        if found is None:
            self._document = self._validator = None
            return False
        self._document, self._validator = found
        return True


class AttemptHeartbeat:
    """The marker heartbeat of one attempt: a thread that renews `hb` until it is stopped.

    It waits on `threading.Event.wait`, so a stop ends it at once. A renewal that finds a
    tombstone or no marker calls `on_end` and ends the thread.
    """

    def __init__(
        self, marker: AttemptMarker, *, interval_s: float, on_end: Callable[[MarkerOutcome], None]
    ) -> None:
        self._marker = marker
        self._interval_s = interval_s
        self._on_end = on_end
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._loop, name=f"firecube-attempt-{marker.run_id}", daemon=True
        )

    def start(self) -> None:
        """Start the thread."""
        self._thread.start()

    def stop(self) -> None:
        """Ask the thread to end; it ends at its next wait."""
        self._stop.set()

    def _loop(self) -> None:
        while not self._stop.wait(self._interval_s):
            if self._stop.is_set():
                return
            try:
                outcome = self._marker.beat()
            except Exception as exc:
                _log.warning("Heartbeat of %s not written: %s", self._marker.uri.to_str(), exc)
                continue
            if outcome is not MarkerOutcome.WRITTEN:
                self._on_end(outcome)
                return


# --- the ledger -----------------------------------------------------------------------------------


NumberedHook = Callable[[int, int, int | None], None]
"""Called with an entry's number, the head its writer saw, and the hint's number then."""


class Ledger:
    """The numbered entries of one control root, read by key and listed shard by shard.

    `after_numbered` runs after a writer's own entry and its last steps; it writes the
    checkpoint when one is due (see `_checkpoint`).
    """

    def __init__(
        self,
        fs: StorageFilesystemFull,
        control: StorageUri,
        *,
        after_numbered: NumberedHook | None = None,
    ) -> None:
        self._fs = fs
        self._control = control
        self._root = control.join(LEDGER_DIRNAME)
        self._known: dict[int, LedgerEntry] = {}
        self._after_numbered = after_numbered
        self.hint: Hint | None = None
        self.hint_read = False

    def head(self) -> int:
        """Return the highest number before the first gap, from the checkpoint's hint on.

        With a hint the shards are listed one by one from the shard of the number after the
        hint's, never one before it. The hint counts only while its own entry is stored: the
        first listing shows it, or one existence check does when it ends the shard before.
        Without a hint that counts, the newest shard that lists a name is listed. A listing
        with a gap and a later number is listed again; a gap that stays ends the head there.
        """
        self.hint = read_hint(self._fs, self._control)
        self.hint_read = True
        if self.hint is not None:
            found = self._head_from(self.hint.n)
            if found is not None:
                return found
            _log.warning(
                "The checkpoint hint of %s names entry %d, which the ledger does not hold; "
                "the head is searched without it",
                self._control.to_str(),
                self.hint.n,
            )
            self.hint = None
        return self.head_by_listing()

    def head_by_listing(self) -> int:
        """Return the head from the shard listing alone; the checkpoint hint is not read.

        The newest shard that lists a name is listed. It reads nothing and writes nothing.
        """
        for shard in reversed(self._shards()):
            numbers = self._numbers(shard)
            if numbers:
                return self._contiguous(shard, numbers)[0]
        return 0

    def holds_an_entry(self) -> bool:
        """Tell whether the ledger holds any entry, from the hint and one shard listing.

        The shard of the hint's number is listed. Without a hint, or when that shard lists
        no entry, the shards are listed from the newest.
        """
        hint = read_hint(self._fs, self._control)
        if hint is not None and self._numbers(hint.n // SHARD_SIZE):
            return True
        return any(self._numbers(shard) for shard in reversed(self._shards()))

    def _head_from(self, anchor: int) -> int | None:
        """The head searched from entry `anchor` on; None when entry `anchor` is not stored."""
        last = anchor
        shard = (last + 1) // SHARD_SIZE
        numbers = self._numbers(shard)
        if anchor // SHARD_SIZE == shard:
            anchored = anchor in numbers
        else:
            anchored = bool(self._fs.exists(entry_uri(self._control, anchor)))
        if not anchored:
            return None
        while True:
            last = self._contiguous_from(shard, numbers, last)
            if last < (shard + 1) * SHARD_SIZE - 1:
                return last
            shard += 1
            numbers = self._numbers(shard)

    def numbered(self, n: int, seen: int) -> None:
        """Tell the hook that this writer's entry `n`, planned at head `seen`, is done.

        A failure of the hook is a warning: the entry stands whatever it does.
        """
        if self._after_numbered is None:
            return
        hint_n = (self.hint.n if self.hint is not None else 0) if self.hint_read else None
        try:
            self._after_numbered(n, seen, hint_n)
        except Exception as exc:
            _log.warning("No checkpoint written after ledger entry %d: %s", n, exc)

    def read(self, n: int) -> LedgerEntry | None:
        """Read entry `n`; None when it is absent.

        Raises:
            ControlPlaneCorruptionError: The entry does not parse.
        """
        if n in self._known:
            return self._known[n]
        try:
            raw = self._fs.read_bytes(entry_uri(self._control, n))
        except FileNotFoundError:
            return None
        entry = self._parse(raw, n)
        self._known[n] = entry
        return entry

    def read_range(self, first: int, last: int) -> list[LedgerEntry]:
        """Read entries `first` to `last`; `last` is read fresh, the others may be known."""
        self._known.pop(last, None)
        found = [self.read(n) for n in range(max(first, 1), last + 1)]
        return [entry for entry in found if entry is not None]

    def find(self, op: str, first: int, last: int) -> LedgerEntry | None:
        """Return the first entry from `first` to `last` that carries `op`; stop at a gap."""
        for n in range(max(first, 1), last + 1):
            entry = self.read(n)
            if entry is None:
                return None
            if entry.op == op:
                return entry
        return None

    def read_through(self, head: int) -> list[LedgerEntry]:
        """Read entries 1 to `head` by key, in number order, up to the first one missing.

        A reader that pinned `head` replays exactly what that head holds, whatever a writer
        added since.
        """
        found: list[LedgerEntry] = []
        for n in range(1, head + 1):
            entry = self.read(n)
            if entry is None:
                break
            found.append(entry)
        return found

    def entries(self) -> list[LedgerEntry]:
        """Read every entry from 1 up to the first gap that stays, in number order."""
        found: list[LedgerEntry] = []
        expected = 1
        for shard in self._shards():
            numbers = self._numbers(shard)
            if not numbers:
                continue
            last, numbers = self._contiguous(shard, numbers)
            if min(numbers) > expected:
                break
            for n in range(expected, last + 1):
                entry = self.read(n)
                if entry is None:
                    return found
                found.append(entry)
            expected = last + 1
            if last < max(numbers):
                break
        return found

    def append(
        self,
        document: Mapping[str, Any],
        *,
        first: int,
        refused: Callable[[LedgerEntry], None] | None = None,
    ) -> LedgerEntry:
        """Create the entry at the first free number from `first`, and return it.

        A refused create reads the entry there: one with the own `op` is the own, any other
        takes the number and is passed to `refused`, which may raise to stop. A create with
        an unknown outcome is read back the same way.
        """
        n, unknown = max(first, 1), 0
        op = str(document["op"])
        while True:
            data = _encode({**document, "n": n})
            try:
                _conditional(self._fs).create_if_absent(entry_uri(self._control, n), data)
            except FileExistsError:
                found = self.read(n)
                if found is not None and found.op == op:
                    return found
                if found is not None:
                    if refused is not None:
                        refused(found)
                    n += 1
                    continue
                unknown += 1  # refused, yet not readable: read again a few times
                if unknown >= _UNKNOWN_OUTCOME_RETRIES:
                    raise
                continue
            except Exception:
                unknown += 1
                found = self.read(n)
                if found is None and unknown < _UNKNOWN_OUTCOME_RETRIES:
                    continue
                if found is None:
                    raise
                if found.op == op:
                    return found
                if refused is not None:
                    refused(found)
                n += 1
                continue
            entry = self._parse(data, n)
            self._known[n] = entry
            return entry

    def _shards(self) -> list[int]:
        try:
            names = _listing(self._fs, self._root)
        except FileNotFoundError:
            return []
        return sorted(int(name) for name in names if _SHARD_NAME.match(name))

    def _numbers(self, shard: int) -> set[int]:
        try:
            names = _listing(self._fs, self._root.join(f"{shard:08d}"))
        except FileNotFoundError:
            return set()
        return {int(m.group(1)) for name in names if (m := _ENTRY_NAME.match(name))}

    def _contiguous_from(self, shard: int, numbers: set[int], after: int) -> int:
        """The last number before the first gap after `after` in `shard`.

        A gap with a later name is listed again once; a gap that stays ends there.
        """
        last = after
        for listing in range(2):
            last = after
            while last + 1 in numbers:
                last += 1
            if listing or not any(n > last for n in numbers):
                break
            numbers = self._numbers(shard) or numbers
        return last

    def _contiguous(self, shard: int, numbers: set[int]) -> tuple[int, set[int]]:
        """The last number before the first gap of `shard`, and the names that decided it.

        A gap with a later name is listed again once; a gap that stays ends there.
        """
        start = max(1, shard * SHARD_SIZE)
        last = start - 1
        for listing in range(2):
            last = start - 1
            while last + 1 in numbers:
                last += 1
            if listing or not any(n > last for n in numbers):
                break
            numbers = self._numbers(shard) or numbers
        return last, numbers

    def _parse(self, raw: bytes, n: int) -> LedgerEntry:
        try:
            return parse_ledger_entry(raw, n=n)
        except (ValueError, TypeError) as exc:
            where = entry_uri(self._control, n).to_str()
            raise ControlPlaneCorruptionError(f"Ledger entry {where} is damaged: {exc}") from exc


def footprint_of(ranges: Mapping[str, list[list[int]]]) -> dict[str, list[list[int]]]:
    """Merge inclusive slot ranges per group, for an entry's footprint.

    An inverted pair counts as the slots between its ends. A reader's subtraction orders
    the pair, so the footprint covers every slot a reader may give the span.
    """
    merged: dict[str, list[list[int]]] = {}
    for group, pairs in ranges.items():
        out: list[list[int]] = []
        ordered = ((int(a), int(b)) for a, b in pairs)
        for first, last in sorted((min(a, b), max(a, b)) for a, b in ordered):
            if out and first <= out[-1][1] + 1:
                out[-1][1] = max(out[-1][1], last)
            else:
                out.append([first, last])
        merged[group] = out
    return merged


def winners(entries: Iterable[LedgerEntry]) -> dict[tuple[str, str | None], LedgerEntry]:
    """Fold entries in number order: the winning terminal entry of each attempt."""
    return first_terminal_entries(entries, window=LEDGER_WINDOW)


# --- state-dependent entries ----------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EntryPlan:
    """The view a state-dependent entry was planned on.

    Attributes:
        base: The ledger head read before the view was read.
        footprint: Merged inclusive slot ranges per group of every span the plan replaces
            or trims, whole; also the read set the interval is checked against.
    """

    base: int
    footprint: Mapping[str, list[list[int]]]


class ReplanLimitError(ManifestError):
    """The entry was planned again `REPLAN_LIMIT` times and is not numbered."""


class _TouchedError(Exception):
    """A create was refused by an entry whose footprint meets the plan."""


def touches_plan(entry: LedgerEntry, footprint: Mapping[str, Iterable[Iterable[int]]]) -> bool:
    """Tell whether `entry` meets the inclusive ranges of `footprint`; an unknown footprint does."""
    if entry.footprint is None:
        return True
    for group, pairs in footprint.items():
        for first, last in (tuple(pair) for pair in pairs):
            if entry.touches(group, int(first), int(last) + 1):
                return True
    return False


def _refusal_check(plan: EntryPlan) -> Callable[[LedgerEntry], None]:
    """Return the `refused` hook of `Ledger.append` that stops at an entry meeting `plan`."""

    def check(found: LedgerEntry) -> None:
        if touches_plan(found, plan.footprint):
            raise _TouchedError(found.n)

    return check


# --- abandon and recovery -------------------------------------------------------------------------


class AbandonOutcome(StrEnum):
    """What an abandon of one attempt found."""

    ABANDONED = "abandoned"
    COMPLETED_FIRST = "completed_first"
    DAMAGED = "damaged"
    NO_MARKER = "no_marker"
    RENEWED = "renewed"


@dataclass(frozen=True, slots=True)
class Settled:
    """The terminal entry that won for one attempt, as an abandon or a recovery found it.

    Attributes:
        outcome: What the abandon found.
        winner: The attempt's winning terminal entry, or None.
        numbered: The abandon entry this call numbered and the head it planned on, or None
            when it numbered none. The caller passes it to `after_abandon`.
    """

    outcome: AbandonOutcome
    winner: LedgerEntry | None
    numbered: tuple[int, int] | None = None


def after_abandon(ledger: Ledger, settled: Settled) -> None:
    """Pass the abandon entry that `settled` numbered to the ledger's hook, once `run.json` follows.

    The hook may write the checkpoint at that number, and the checkpoint keeps a run summary
    only when it reads `run.json` with the abandon recorded. A caller whose record write
    fails may skip this call; a later writer then writes the checkpoint.
    """
    if settled.numbered is not None:
        ledger.numbered(*settled.numbered)


class MarkerRenewedError(Exception):
    """The marker's `hb` moved, or is fresh, since the reader saw it stale."""


def tombstone(
    fs: StorageFilesystemFull,
    ledger: Ledger,
    control: StorageUri,
    run_id: str,
    attempt: str,
    *,
    observed_hb: float | None = None,
) -> MarkerView | None:
    """Tombstone the marker of exactly this attempt by compare-and-swap.

    A marker without `op` gets the abandon's token and the ledger head as `seen`, so whoever
    removes it later finds the abandon. With `observed_hb` the swap happens only while the
    marker's `hb` equals it and is stale. Returns the tombstoned marker, or None when it is gone.

    Raises:
        MarkerRenewedError: `observed_hb` was given and the marker was renewed or is fresh.
    """
    uri = marker_uri(control, run_id, attempt)
    head: int | None = None
    for _ in range(_CAS_RETRIES):
        found = read_marker(fs, uri)
        if found is None:
            return None
        document, validator = found
        current = MarkerView(run_id, attempt, uri, document, validator)
        if document.get("tomb"):
            return current
        if observed_hb is not None and (current.heartbeat != observed_hb or not current.stale()):
            raise MarkerRenewedError(uri.to_str())
        update: dict[str, Any] = {**document, "tomb": True}
        if not document.get("op"):
            head = ledger.head() if head is None else head
            update.update(op=abandon_token(run_id, attempt), seen=head)
        try:
            validator = _conditional(fs).compare_replace(uri, validator, _encode(update))
        except PreconditionFailed:
            continue
        return MarkerView(run_id, attempt, uri, update, validator)
    raise ManifestError(f"Attempt marker {uri.to_str()} kept changing under its abandon")


def abandon_token(run_id: str, attempt: str) -> str:
    """Return the token of the abandon of `attempt` of run `run_id`.

    Every upgraded run shares `LEGACY_ATTEMPT`, so its token appends the run id.
    """
    token = f"{LedgerKind.ABANDON.value}:{attempt}"
    return f"{token}:{run_id}" if attempt == LEGACY_ATTEMPT else token


def number_abandon(ledger: Ledger, view: MarkerView | None, run_id: str, attempt: str) -> Settled:
    """Number the abandon of a tombstoned attempt and read back whether it took effect.

    It does not call the ledger's hook: the caller rewrites `run.json`, then calls
    `after_abandon`.
    """
    seen = view.seen if view is not None else None
    start = ledger.head() if seen is None else seen
    own = ledger.append(
        {
            "kind": LedgerKind.ABANDON.value,
            "op": abandon_token(run_id, attempt),
            "run_id": run_id,
            "attempt": attempt,
            "seen": None,
            "base": start,
            "footprint": {},
            "replans": 0,
        },
        first=start + 1,
    )
    window = ledger.read_range((seen if seen is not None else own.n - 1) + 1, own.n)
    winner = winners(window).get((run_id, attempt))
    numbered = (own.n, start)
    if winner is not None and winner.kind is not LedgerKind.ABANDON:
        return Settled(AbandonOutcome.COMPLETED_FIRST, winner, numbered)
    return Settled(AbandonOutcome.ABANDONED, winner or own, numbered)


def settle_attempt(
    fs: StorageFilesystemFull, ledger: Ledger, control: StorageUri, view: MarkerView
) -> Settled:
    """Make sure a stale or tombstoned attempt has a terminal entry, and return the winner.

    It reads the run's `run.json` first: a damaged record settles nothing and returns DAMAGED.
    The marker is then tombstoned, only while its `hb` is the stale `hb` of `view`; a
    renewed marker settles nothing and returns RENEWED, and a marker that is gone abandons
    nothing and returns NO_MARKER: whoever removed it saw the attempt's terminal entry. A
    marker with `op` is then searched for from `seen + 1` to `seen + H`; a hit that is a
    terminal entry of the attempt settles it. Otherwise the attempt's abandon is numbered,
    and the caller calls `after_abandon` once `run.json` follows the winner.
    Recovery never completes a run: it only finds a completion its own attempt numbered.
    """
    found = read_run_record(fs, control.join(RUNS_DIRNAME, view.run_id, "run.json"), view.run_id)
    if found is not None and found.record.is_damaged:
        return Settled(AbandonOutcome.DAMAGED, None)
    try:
        marked = tombstone(
            fs, ledger, control, view.run_id, view.attempt, observed_hb=view.heartbeat
        )
    except MarkerRenewedError:
        return Settled(AbandonOutcome.RENEWED, None)
    if marked is None:
        return Settled(AbandonOutcome.NO_MARKER, None)
    current = marked
    if current.op is not None and current.seen is not None:
        found = ledger.find(current.op, current.seen + 1, current.seen + LEDGER_WINDOW)
        if found is not None:
            window = ledger.read_range(current.seen + 1, found.n)
            winner = winners(window).get((view.run_id, view.attempt))
            if winner is not None:
                outcome = (
                    AbandonOutcome.ABANDONED
                    if winner.kind is LedgerKind.ABANDON
                    else AbandonOutcome.COMPLETED_FIRST
                )
                return Settled(outcome, winner)
    return number_abandon(ledger, current, view.run_id, view.attempt)


# --- the writer of one attempt --------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CommitResult:
    """The own entry of a commit and whether it took effect."""

    entry: LedgerEntry
    in_effect: bool
    winner: LedgerEntry | None


class LedgerRunWriter(RunEventWriter):
    """The writer of one attempt of a run in the ledger layout.

    A writer that creates the run starts a new attempt: marker, heartbeat thread, then
    `run.json` by compare-and-swap; a restart first abandons the attempt `run.json` names.
    A writer given `resume_meta` joins the attempt that `run.json` names. Segments are named
    per attempt and created if absent. `finalize` numbers the attempt's terminal entry.
    """

    def __init__(
        self,
        *,
        attempt_heartbeat_s: float = ATTEMPT_HEARTBEAT_S,
        after_numbered: NumberedHook | None = None,
        **kwargs: Any,
    ):
        """Bind the writer; `kwargs` are the arguments of `RunEventWriter`.

        `after_numbered` runs after the attempt's own entry and its last steps.
        """
        self._attempt: str | None = None
        self._marker: AttemptMarker | None = None
        self._heartbeat: AttemptHeartbeat | None = None
        self._run_validator: str | None = None
        self._segments: list[str] = []
        # The digest of each segment this writer created, from the bytes it created.
        self._digests: dict[str, SegmentDigest] = {}
        self._footprint: dict[str, list[list[int]]] | None = {}
        # A replacement event names span keys only: its slots are known when an own span
        # declares them under REPLACES_INDEX_RANGES.
        self._replacing = False
        self._declared = False
        # Whether an event holds a keyed record that is neither a run record nor a span.
        self._other = False
        # Segments of a joined attempt written before the join; their footprint is added
        # at the commit.
        self._inherited: list[str] = []
        # The commit whose entry may exist but whose read-back did not settle: op, seen.
        self._pending: tuple[str, int] | None = None
        self._joined = False
        self._ended = False
        self._abandoned = False
        self._producer: Any = None
        self._attempt_heartbeat_s = float(attempt_heartbeat_s)
        self._ledger = Ledger(kwargs["fs"], kwargs["control_uri"], after_numbered=after_numbered)
        # The own entry this writer numbered and the head it saw, once its commit settled.
        self._numbered: tuple[int, int] | None = None
        super().__init__(**kwargs)

    @property
    def attempt(self) -> str | None:
        """The attempt this writer writes, or None for a run recorded before the ledger."""
        return self._attempt

    @property
    def own_segments(self) -> list[str]:
        """The names of the segments of this attempt that this writer knows, in order."""
        return list(self._segments)

    @property
    def recorded_status(self) -> str:
        """The status this writer last recorded; after `finalize`, the state that won."""
        return self._status

    def refuse_ended_marker(self) -> None:
        """Read the own marker from storage; a tombstone or no marker ends the attempt.

        One plain read, outside the marker's lock: a heartbeat write in flight never delays it.

        Raises:
            RunAlreadyTerminalError: The marker is a tombstone or gone.
            ControlPlaneCorruptionError: The marker's bytes are not a JSON object.
        """
        if self._marker is None:
            return
        found = read_marker(self._fs, self._marker.uri)
        if found is None:
            outcome = MarkerOutcome.GONE
        elif found[0].get("tomb"):
            outcome = MarkerOutcome.TOMB
        else:
            outcome = MarkerOutcome.WRITTEN
        if outcome is not MarkerOutcome.WRITTEN:
            self._lost_marker(outcome)
            raise self._abandoned_error(
                "its attempt marker is a tombstone"
                if outcome is MarkerOutcome.TOMB
                else "its attempt marker is gone"
            )

    @property
    def pending(self) -> bool:
        """True while a terminal entry of this attempt may exist that no read-back settled."""
        return self._pending is not None

    # --- start ------------------------------------------------------------------------------

    def _open(self, resume_meta: dict[str, Any] | None) -> None:
        if resume_meta is not None:
            self._join(resume_meta)
            return
        self._attempt = new_attempt_id()
        self._marker = AttemptMarker(self._fs, self._control_uri, self._run_id, self._attempt)
        self._marker.create()
        self._heartbeat = AttemptHeartbeat(
            self._marker, interval_s=self._attempt_heartbeat_s, on_end=self._lost_marker
        )
        self._heartbeat.start()
        try:
            self._make_run_dirs()
            self._take_over_run_record()
            self._refuse_abandoned_start()
        except BaseException:
            # The writer is never cached: stop renewing, so the marker goes stale for recovery.
            self._heartbeat.stop()
            self._marker.close()
            raise
        self._part_index = 0
        self._finish_lagging_records()

    def _refuse_abandoned_start(self) -> None:
        """Read the marker back after `run.json` names this attempt; refuse an abandoned start.

        An abandon that tombstoned the marker before `run.json` named the attempt found
        nothing to rewrite, so this attempt records itself abandoned and stops.

        Raises:
            RunAlreadyTerminalError: The marker is a tombstone or gone.
        """
        assert self._marker is not None and self._attempt is not None
        outcome = self._marker.check()
        if outcome is MarkerOutcome.WRITTEN:
            return
        with contextlib.suppress(Exception):
            rewrite_attempt_record(
                self._fs,
                self._run_meta_uri,
                run_id=self._run_id,
                attempt=self._attempt,
                change=attempt_record_change(RunState.ABANDONED, ledger_number=None, again=True),
            )
        self._end(remove_marker=False)
        raise self._abandoned_error("its attempt marker was tombstoned while it started")

    def _join(self, resume_meta: dict[str, Any]) -> None:
        """Continue the attempt `run.json` names, from another writer of this process or another."""
        attempt = resume_meta.get("attempt")
        self._attempt = attempt if isinstance(attempt, str) else self._only_live_attempt()
        if self._attempt is not None:
            self._marker = AttemptMarker(self._fs, self._control_uri, self._run_id, self._attempt)
        self._part_index = self._next_own_index()
        self._inherited = list(self._segments)
        self._joined = True

    def _only_live_attempt(self) -> str | None:
        """The attempt of the one marker of this run that is no tombstone, for a lost `run.json`."""
        try:
            views = view_markers(self._fs, self._control_uri)
        except Exception as exc:
            _log.debug("Markers of run %s not listed: %s", self._run_id, exc)
            return None
        live = [view.attempt for view in views if view.run_id == self._run_id and not view.tomb]
        return live[0] if len(live) == 1 else None

    def _take_over_run_record(self) -> None:
        """Write the first `run.json` of the attempt by compare-and-swap.

        A record that names another unfinished attempt has that attempt abandoned first.
        """
        assert self._attempt is not None
        payload = self._run_meta_payload()
        payload["attempt"] = self._attempt
        data = _encode(payload)
        for _ in range(_CAS_RETRIES):
            found = read_run_record(self._fs, self._run_meta_uri, self._run_id)
            if found is None:
                try:
                    self._run_validator = _conditional(self._fs).create_if_absent(
                        self._run_meta_uri, data
                    )
                except FileExistsError:
                    continue
                self._last_meta_write = time.time()
                return
            if not found.record.is_terminal:
                # A record that names no attempt belongs to the legacy attempt of an upgraded run.
                self._abandon_previous(found.attempt or LEGACY_ATTEMPT)
            try:
                self._run_validator = _conditional(self._fs).compare_replace(
                    self._run_meta_uri, found.validator, data
                )
            except PreconditionFailed:
                continue
            self._last_meta_write = time.time()
            return
        raise ManifestError(f"run.json of run {self._run_id} kept changing under its restart")

    def _abandon_previous(self, previous: str) -> None:
        """Abandon the attempt `run.json` names; the take-over that follows replaces its record.

        The replaced record names the new attempt, so no summary of the abandoned attempt
        follows from it, and the hook runs at once.
        """
        view = tombstone(self._fs, self._ledger, self._control_uri, self._run_id, previous)
        if view is not None:  # a marker that is gone means nothing is abandoned
            after_abandon(self._ledger, number_abandon(self._ledger, view, self._run_id, previous))

    def _finish_lagging_records(self) -> None:
        """Write `run.json` of an attempt whose entry took effect and whose record lags.

        Best effort: a failure here never stops this attempt.
        """
        try:
            views = view_markers(self._fs, self._control_uri)
        except Exception as exc:
            _log.debug("Markers not listed while finishing lagging records: %s", exc)
            return
        for view in views:
            if view.attempt == self._attempt or not (view.document or {}).get("done"):
                continue
            try:
                finish_record(self._fs, self._ledger, self._control_uri, view)
            except Exception as exc:
                _log.debug("Record of run %s not finished: %s", view.run_id, exc)

    def _next_own_index(self) -> int:
        """The next segment index of the attempt, from one listing of the run directory."""
        if self._attempt is None:
            return self._discover_next_part_index()
        pattern = re.compile(rf"events-{re.escape(self._attempt)}-(\d+)\.jsonl$")
        try:
            names = _listing(self._fs, self._run_uri)
        except FileNotFoundError:
            return 0
        found = [int(m.group(1)) for name in names if (m := pattern.search(name))]
        self._segments = sorted(name for name in names if pattern.search(name))
        if self._attempt == LEGACY_ATTEMPT:
            # The upgrade's attempt of a run started before the ledger owns its old segments.
            older = sorted(name for name in names if _OLD_SEGMENT_NAME.fullmatch(name))
            self._segments = older + self._segments
        return max(found, default=-1) + 1

    # --- writes -----------------------------------------------------------------------------

    def append(
        self,
        event_type: str,
        record: dict[str, Any],
        *,
        meta: dict[str, Any] | None = None,
        flush: bool = False,
    ) -> Any:
        """Append an event of this attempt; an attempt that ended refuses."""
        self._refuse_if_ended()
        self._note_footprint(event_type, record)
        found = record.get("meta")
        if isinstance(found, dict) and found.get("producer") is not None:
            self._producer = found["producer"]
        return super().append(event_type, record, meta=meta, flush=flush)

    def _segment_name(self, index: int) -> str:
        return (
            f"events-{self._attempt}-{index:05d}.jsonl"
            if self._attempt
            else super()._segment_name(index)
        )

    def _write_segment(self, name: str, data: bytes) -> None:
        self._refuse_if_ended()
        uri = self._run_uri.join(name)
        try:
            _conditional(self._fs).create_if_absent(uri, data)
        except FileExistsError as exc:
            if not self._segment_holds(uri, data):
                raise ManifestError(
                    f"Segment {name} of run {self._run_id} exists already; another writer of "
                    "the same attempt wrote it."
                ) from exc
        except Exception:
            # The outcome is unknown: the same bytes mean the create landed.
            if not self._segment_holds(uri, data):
                raise
        self._segments.append(name)
        self._digests[name] = SegmentDigest.of(data)

    def _segment_holds(self, uri: StorageUri, data: bytes) -> bool:
        """Read the segment once; tell whether it holds exactly `data`. A failed read is no."""
        try:
            raw, _ = _conditional(self._fs).read_snapshot(uri)
        except Exception:
            return False
        return raw == data

    def _write_run_meta(
        self,
        *,
        error: str | None = None,
        completed: bool = False,
        timestamps_skipped: int = 0,
    ) -> None:
        payload = self._run_meta_payload(
            error=error, completed=completed, timestamps_skipped=timestamps_skipped
        )
        self._write_own_record(payload)

    def _write_own_record(self, payload: dict[str, Any], *, final: bool = False) -> None:
        """Write `run.json` by compare-and-swap while it names this attempt.

        A refusal is read back: a record of this attempt that is not terminal is tried again;
        anything else ends the attempt. With `final`, a record of this attempt that is terminal
        already is accepted: another writer finished it from the entry.

        Raises:
            RunAlreadyTerminalError: The record names another attempt or ended this one.
        """
        if self._attempt is None:
            raise self._ended_error("it was recorded before the ledger layout")
        payload["attempt"] = self._attempt
        data = _encode(payload)
        for _ in range(_CAS_RETRIES):
            if self._run_validator is None:
                found = read_run_record(self._fs, self._run_meta_uri, self._run_id)
                if found is None:
                    # A lost record is written again by the attempt its marker names.
                    try:
                        self._run_validator = _conditional(self._fs).create_if_absent(
                            self._run_meta_uri, data
                        )
                    except FileExistsError:
                        continue
                    self._last_meta_write = time.time()
                    return
                # The upgrade's attempt takes over the record of a run started before the
                # ledger, which names no attempt.
                adopts = (
                    found.attempt is None
                    and self._attempt == LEGACY_ATTEMPT
                    and found.record.payload is not None
                    and not found.record.is_damaged
                )
                if found.attempt != self._attempt and not adopts:
                    self._abandoned = True
                    raise self._ended_error("its run.json names another attempt or is gone")
                if found.record.is_terminal:
                    if final:
                        return
                    self._abandoned = True
                    raise self._ended_error("its run.json records it ended")
                self._run_validator = found.validator
            try:
                self._run_validator = _conditional(self._fs).compare_replace(
                    self._run_meta_uri, self._run_validator, data
                )
            except PreconditionFailed:
                self._run_validator = None
                continue
            self._last_meta_write = time.time()
            return
        raise ManifestError(f"run.json of run {self._run_id} kept changing under its writer")

    def _note_footprint(self, event_type: str, record: Mapping[str, Any]) -> None:
        """Add the slot ranges an event touches to the footprint; unknown extents make it None.

        A span record of another run is a copy a removal writes, so its ranges count, and so
        do the ranges it overwrites. An own span counts its ranges and the ranges it declares
        under REPLACES_INDEX_RANGES; one that overwrites earlier spans without that
        declaration makes the footprint unknown.
        A keyed record that is neither a run record nor a span sets `other`.
        """
        if record.get("key") and record.get("type") not in ("run", "span"):
            self._other = True
        if self._footprint is None:
            return
        if event_type == EVENT_REPLACEMENT_COMMITTED:
            self._replacing = True
            return
        if record.get("type") != "span":
            return
        meta = record.get("meta") if isinstance(record.get("meta"), dict) else {}
        assert isinstance(meta, dict)
        group = str(meta.get("group", "") or "")
        own = str(meta.get("run_id", "") or "") == self._run_id and event_type != (
            EVENT_RECORD_REPLACED
        )
        declared = meta.get(REPLACES_INDEX_RANGES) if own else None
        if own and meta.get("overwrites_index_ranges") and not isinstance(declared, list):
            self._footprint = None
            return
        if isinstance(declared, list):
            self._declared = True
            self._add_footprint({group: declared})
        # The slots a span overwrites are part of its extent: a copy that ends or trims an
        # overwriting span changes what readers subtract there.
        overwrites = meta.get("overwrites_index_ranges")
        if isinstance(overwrites, list):
            self._add_footprint({group: overwrites})
        payload = record.get("span") if isinstance(record.get("span"), dict) else {}
        assert isinstance(payload, dict)
        ranges = payload.get("time_index_ranges") or []
        if isinstance(ranges, list):
            self._add_footprint({group: ranges})

    def _add_footprint(self, ranges: Mapping[str, Iterable[Any]]) -> None:
        """Add inclusive pairs per group to a known footprint; malformed pairs are left out."""
        if self._footprint is None:
            return
        for group, pairs in ranges.items():
            found = [p for p in pairs if isinstance(p, list | tuple) and len(p) == 2]
            self._footprint.setdefault(group, []).extend([int(a), int(b)] for a, b in found)

    def _entry_footprint(self) -> dict[str, list[list[int]]] | None:
        """The footprint the entry records: None while a replacement declares no slots."""
        if self._footprint is None or (self._replacing and not self._declared):
            return None
        return footprint_of(self._footprint)

    def _entry_run(self) -> dict[str, Any]:
        """The entry's `run`: the directory, the segments it freezes, and their digests.

        Each segment is created whole and never written again, so every segment this writer
        created is frozen. A segment written before a join has no digest.
        """
        digests = {
            name: self._digests[name].document() for name in self._segments if name in self._digests
        }
        return {
            "dir": run_dir_key(self._run_id),
            "segments": list(self._segments),
            "segment_digests": digests,
        }

    # --- end --------------------------------------------------------------------------------

    def finalize(
        self,
        *,
        status: str,
        error: str | None = None,
        timestamps_skipped: int = 0,
        kind: LedgerKind | None = None,
        numbered: bool = True,
        plan: EntryPlan | None = None,
        replan: Callable[[], EntryPlan] | None = None,
    ) -> None:
        """End the attempt: entry, `run.json`, marker removal; `recorded_status` tells the state.

        `kind` defaults to the kind of `status`. With `numbered` False the run was refused
        before its first payload write: `run.json` records `status`, the marker goes, and no
        number is taken. Once the entry takes effect, a failed later step only warns. An
        earlier entry of the attempt that took effect decides the state, not `status`.
        With `plan`, the entry depends on earlier state: see `_commit`; `replan` appends the
        events of a new plan and returns it.

        Raises:
            RunAlreadyTerminalError: The attempt was abandoned before its entry, or its
                entry is void because an abandon came first; `run.json` then records it
                abandoned.
            CommitOutcomeUnknownError: The entry may exist but the ledger read back failed.
            ReplanLimitError: The entry was planned again `REPLAN_LIMIT` times; nothing is
                numbered and the attempt stays open.
        """
        if not is_terminal_status(status):
            self.flush()
            return
        self._refuse_if_ended()
        self._updated_at = time.time()
        self._flush_segment()
        if not numbered:
            self._status = status
            try:
                self._write_own_record(
                    self._run_meta_payload(error=error, completed=True), final=True
                )
            finally:
                self._end(remove_marker=True)
            return
        state = RunState(status)
        result = self._commit(kind or _kind_of(state), plan=plan, replan=replan)
        if result.in_effect:
            won = result.entry.state or state
            if won is not state:
                _log.warning(
                    "Run %s of %s is %s by ledger entry %d of its attempt, so the %s recorded "
                    "after it changes nothing.",
                    self._run_id,
                    self._product,
                    won.value,
                    result.entry.n,
                    status,
                )
                error = error if won is RunState.FAILED else None
            self._status = won.value
            recorded = self._after_entry(
                lambda: self._write_own_record(
                    {
                        **self._run_meta_payload(
                            error=error, completed=True, timestamps_skipped=timestamps_skipped
                        ),
                        "ledger_number": result.entry.n,
                    },
                    final=True,
                ),
                step="run.json",
                n=result.entry.n,
            )
            if not recorded and self._marker is not None:
                # A record that lags keeps the marker, marked `done`, so the next writer
                # finds the entry and finishes the record.
                with contextlib.suppress(Exception):
                    self._marker.update(done=result.entry.n)
            self._after_entry(
                lambda: self._end(remove_marker=recorded), step="marker removal", n=result.entry.n
            )
            self._checkpoint_if_due()
            return
        self._status = RunState.ABANDONED.value
        attempt = cast(str, self._attempt)
        winner = result.winner
        settled: Settled | None = None
        with contextlib.suppress(Exception):
            if winner is None:
                # Void by the window H: the attempt still gets a terminal entry.
                settled = number_abandon(self._ledger, None, self._run_id, attempt)
                winner = settled.winner
        with contextlib.suppress(Exception):
            rewrite_attempt_record(
                self._fs,
                self._run_meta_uri,
                run_id=self._run_id,
                attempt=attempt,
                change=attempt_record_change(RunState.ABANDONED, ledger_number=None, again=True),
            )
        # The hook runs after `run.json` records the abandon, so a checkpoint keeps its summary.
        self._checkpoint_if_due()
        if settled is not None:
            after_abandon(self._ledger, settled)
        with contextlib.suppress(Exception):
            self._end(remove_marker=True)
        raise RunAlreadyTerminalError(
            Message(
                "Run {run_id} of {product} is abandoned: ledger entry {abandon_n} ended its "
                "attempt before its completion, entry {own_n}, could take effect, so the "
                "completion is void and run.json records the run abandoned. Nothing it wrote "
                "counts; run the ingest again to write its data.",
                run_id=self._run_id,
                product=self._product,
                abandon_n=winner.n if winner is not None else "unknown",
                own_n=result.entry.n,
            )
        )

    def _commit(
        self,
        kind: LedgerKind,
        *,
        plan: EntryPlan | None = None,
        replan: Callable[[], EntryPlan] | None = None,
    ) -> CommitResult:
        """Write `seen` and `op` into the marker, create the entry, read back its effect.

        With `plan`, the entries from `plan.base + 1` to the head are read before the
        create, and a create another entry took reads that entry; one that meets the union
        of the footprints of every plan so far makes the writer call `replan` and start
        again. A plain completion has no plan and is never planned again.

        Raises:
            RunAlreadyTerminalError: The marker is a tombstone or gone; nothing is numbered.
            ReplanLimitError: The plan changed under the writer `REPLAN_LIMIT` times.
        """
        if self._marker is None or self._attempt is None:
            raise self._ended_error("it holds no attempt marker of the ledger layout")
        settled = self._reconcile_pending()
        if settled is not None:
            return settled
        op = f"{kind.value}:{self._attempt}"
        self._inherit_footprint()
        replans = 0
        # The read set grows with every plan: the events of earlier plans stay in the
        # attempt's segments, so an entry touching any of them still matters.
        checked: dict[str, list[list[int]]] = {}
        read: EntryPlan | None = None
        while True:
            if plan is not None:
                self._add_footprint(plan.footprint)
                self._flush_segment()
                for group, pairs in plan.footprint.items():
                    checked.setdefault(group, []).extend([int(a), int(b)] for a, b in pairs)
                read = EntryPlan(base=plan.base, footprint=footprint_of(checked))
            seen = self._ledger.head()
            if read is not None and self._interval_touches(read, op, seen):
                plan, replans = self._planned_again(replan, replans)
                continue
            self._write_commit_marker(seen, op)
            refused = None if read is None else _refusal_check(read)
            try:
                entry = self._ledger.append(
                    {
                        "kind": kind.value,
                        "op": op,
                        "run_id": self._run_id,
                        "attempt": self._attempt,
                        "seen": seen,
                        "base": seen if plan is None else plan.base,
                        "footprint": self._entry_footprint(),
                        "other": self._other,
                        "run": self._entry_run(),
                        "producer": self._producer,
                        "replans": replans,
                    },
                    first=seen + 1,
                    refused=refused,
                )
            except _TouchedError:
                # No create of this token landed: every refused number holds another entry.
                self._pending = None
                plan, replans = self._planned_again(replan, replans)
                continue
            break
        result = self._read_back(entry, seen)
        self._pending = None
        self._numbered = (entry.n, seen)
        return result

    def _checkpoint_if_due(self) -> None:
        """Pass the own entry of this commit to the ledger's hook, once."""
        numbered, self._numbered = self._numbered, None
        if numbered is not None:
            self._ledger.numbered(*numbered)

    def _write_commit_marker(self, seen: int, op: str) -> None:
        """Write `seen` and `op` into the own marker; a tombstone or no marker ends the attempt.

        Raises:
            RunAlreadyTerminalError: The marker is a tombstone or gone.
        """
        assert self._marker is not None
        outcome = self._marker.update(seen=seen, op=op)
        if outcome is not MarkerOutcome.WRITTEN:
            self._end(remove_marker=False)
            reason = (
                "its attempt marker is a tombstone"
                if outcome is MarkerOutcome.TOMB
                else "its attempt marker is gone"
            )
            raise self._abandoned_error(reason)
        self._pending = (op, seen)

    def _interval_touches(self, plan: EntryPlan, op: str, seen: int) -> bool:
        """Tell whether an entry from `plan.base + 1` to `seen` meets the plan's footprint."""
        if seen <= plan.base:
            return False
        return any(
            entry.op != op and touches_plan(entry, plan.footprint)
            for entry in self._ledger.read_range(plan.base + 1, seen)
        )

    def _planned_again(
        self, replan: Callable[[], EntryPlan] | None, replans: int
    ) -> tuple[EntryPlan, int]:
        """Plan the entry again on a new view.

        Raises:
            ReplanLimitError: `REPLAN_LIMIT` plans again were made, or none can be made.
        """
        if replan is None or replans >= REPLAN_LIMIT:
            raise ReplanLimitError(
                Message(
                    "Run {run_id} of {product}: other entries changed the spans it changes "
                    "{replans} times while it committed, so it records nothing. Run it again.",
                    run_id=self._run_id,
                    product=self._product,
                    replans=replans,
                )
            )
        _log.info(
            "Run %s of %s plans its entry again: a newer entry changed the spans it changes",
            self._run_id,
            self._product,
        )
        return replan(), replans + 1

    def _read_back(self, entry: LedgerEntry, seen: int) -> CommitResult:
        """Read the window `seen + 1` to the entry and tell whether the entry took effect.

        A failed read is tried again a few times.

        Raises:
            CommitOutcomeUnknownError: The window stayed unreadable; the commit stays pending.
        """
        failure: Exception | None = None
        for _ in range(_UNKNOWN_OUTCOME_RETRIES):
            try:
                window = self._ledger.read_range(seen + 1, entry.n)
            except Exception as exc:
                failure = exc
                continue
            winner = winners(window).get((self._run_id, cast(str, self._attempt)))
            in_effect = winner is not None and winner.n == entry.n
            return CommitResult(entry=entry, in_effect=in_effect, winner=winner)
        raise CommitOutcomeUnknownError(
            Message(
                "Run {run_id} of {product}: ledger entry {n} of its attempt exists, but reading "
                "the ledger back failed: {error}. Whether the entry took effect is not known; "
                "the next terminal record of the attempt, or the stale sweep, finds it.",
                run_id=self._run_id,
                product=self._product,
                n=entry.n,
                error=failure,
            )
        ) from failure

    def _reconcile_pending(self) -> CommitResult | None:
        """Settle an earlier commit of this attempt before another one starts.

        The pending token is this writer's, else the `op` and `seen` the marker stores; an
        abandon's token is not the attempt's own. The token is searched from `seen + 1` to
        `seen + H` and the original window decides. Returns None when no entry carries it.

        Raises:
            CommitOutcomeUnknownError: The ledger cannot be read; the commit stays pending.
        """
        assert self._marker is not None and self._attempt is not None
        pending = self._pending
        if pending is None and not self._joined:
            return None  # the marker holds no token this writer did not write
        if pending is None:
            self._marker.check()
            stored = self._marker.document or {}
            op, seen = stored.get("op"), stored.get("seen")
            if (
                not isinstance(op, str)
                or op == abandon_token(self._run_id, self._attempt)
                or not isinstance(seen, int)
                or isinstance(seen, bool)
            ):
                return None
            pending = (op, seen)
        op, seen = pending
        try:
            found = self._ledger.find(op, seen + 1, seen + LEDGER_WINDOW)
        except Exception as exc:
            self._pending = pending
            raise CommitOutcomeUnknownError(
                Message(
                    "Run {run_id} of {product}: its earlier terminal entry cannot be looked up: "
                    "{error}. Nothing more is recorded until it is found.",
                    run_id=self._run_id,
                    product=self._product,
                    error=exc,
                )
            ) from exc
        if found is None:
            self._pending = None
            return None
        self._pending = pending
        result = self._read_back(found, seen)
        self._pending = None
        return result

    def _inherit_footprint(self) -> None:
        """Add the footprint of the segments a joined attempt wrote before the join.

        Each event goes through `_note_footprint`, as it did when it was written. A segment
        that cannot be read or parsed makes the footprint unknown.
        """
        inherited, self._inherited = self._inherited, []
        for name in inherited:
            if self._footprint is None:
                return
            try:
                raw = self._fs.read_bytes(self._run_uri.join(name))
                events = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line]
            except Exception as exc:
                _log.debug("Segment %s of run %s not read: %s", name, self._run_id, exc)
                self._footprint = None
                return
            for event in events:
                record = event.get("record") if isinstance(event, dict) else None
                if not isinstance(record, dict):
                    self._footprint = None
                    return
                self._note_footprint(str(event.get("event_type", "")), record)

    def _after_entry(self, step_fn: Callable[[], None], *, step: str, n: int) -> bool:
        """Run one step after the entry took effect; a failure warns and records no failure.

        Returns whether the step succeeded.
        """
        try:
            step_fn()
            return True
        except Exception as exc:
            _log.warning(
                "Run %s of %s is complete by ledger entry %d, but its %s failed: %s. The run "
                "stays complete; the next writer or the stale sweep finishes its run record.",
                self._run_id,
                self._product,
                n,
                step,
                exc,
            )
            return False

    def _end(self, *, remove_marker: bool) -> None:
        """Stop the heartbeat and, with `remove_marker`, remove the marker as the attempt exits."""
        self._ended = True
        if self._heartbeat is not None:
            self._heartbeat.stop()
        if self._marker is None:
            return
        if remove_marker:
            self._marker.remove()
        else:
            self._marker.close()

    def close(self) -> None:
        """Stop the heartbeat; the marker stays for the attempt or the stale sweep."""
        if self._heartbeat is not None:
            self._heartbeat.stop()
        if self._marker is not None:
            self._marker.close()

    def _lost_marker(self, outcome: MarkerOutcome) -> None:
        """Take a renewal that found a tombstone, or no marker, as the end of the attempt."""
        if self._ended:
            return
        self._abandoned = True
        _log.warning(
            "Run %s of %s: its attempt marker is %s, so the attempt stops writing",
            self._run_id,
            self._product,
            "a tombstone" if outcome is MarkerOutcome.TOMB else "gone",
        )

    def _refuse_if_ended(self) -> None:
        if self._abandoned:
            raise self._abandoned_error("another process abandoned it")
        if self._ended:
            raise self._ended_error("its attempt ended")

    def _abandoned_error(self, reason: str) -> RunAlreadyTerminalError:
        return RunAlreadyTerminalError(
            Message(
                "Run {run_id} of {product} was abandoned by another process ({reason}), so "
                "this process records no outcome for it.",
                run_id=self._run_id,
                product=self._product,
                reason=reason,
            )
        )

    def _ended_error(self, reason: str) -> RunAlreadyTerminalError:
        return RunAlreadyTerminalError(
            Message(
                "Run {run_id} of {product} records no outcome from this writer: {reason}.",
                run_id=self._run_id,
                product=self._product,
                reason=reason,
            )
        )


def _kind_of(state: RunState) -> LedgerKind:
    return {RunState.COMPLETE: LedgerKind.COMPLETE, RunState.FAILED: LedgerKind.FAILED}.get(
        state, LedgerKind.ABANDON
    )


def append_ended_attempt_event(
    fs: StorageFilesystemFull,
    control: StorageUri,
    *,
    product: str,
    run_id: str,
    attempt: str,
    event_type: str,
    record: dict[str, Any],
) -> str:
    """Append one event to an ended attempt as its next segment, created if absent.

    The attempt's entry freezes its segment list, so this segment changes no fold and no
    answer. It writes no `run.json` and no entry. Returns the segment name.

    Raises:
        ManifestError: The segment exists already; another writer of the attempt wrote it.
    """
    run_uri = control.join(RUNS_DIRNAME, run_id)
    pattern = re.compile(rf"events-{re.escape(attempt)}-(\d+)\.jsonl$")
    try:
        names = _listing(fs, run_uri)
    except FileNotFoundError:
        names = []
    index = max((int(m.group(1)) for name in names if (m := pattern.search(name))), default=-1)
    index += 1
    event = ChunkEvent(
        event_id=f"{run_id}:{index:05d}:{0:06d}",
        event_type=event_type,
        product=product,
        run_id=run_id,
        timestamp=float(time.time()),
        record=dict(record),
        meta=dict(record.get("meta") or {}),
    )
    name = f"events-{attempt}-{index:05d}.jsonl"
    data = f"{json.dumps(event.to_dict(), separators=(',', ':'))}\n".encode()
    try:
        _conditional(fs).create_if_absent(run_uri.join(name), data)
    except FileExistsError as exc:
        raise ManifestError(
            f"Segment {name} of run {run_id} exists already; another writer of the same "
            "attempt wrote it."
        ) from exc
    return name


def finish_record(
    fs: StorageFilesystemFull, ledger: Ledger, control: StorageUri, view: MarkerView
) -> bool:
    """Write `run.json` of an attempt that marked its entry `done` while its record lags.

    Only the attempt itself marks `done`, after its entry took effect and its own write of
    `run.json` failed. The marker stays. Returns whether `run.json` was written.
    """
    done = view.document.get("done") if view.document else None
    if not isinstance(done, int) or isinstance(done, bool) or view.op is None:
        return False
    run_meta = control.join(RUNS_DIRNAME, view.run_id, "run.json")
    found = read_run_record(fs, run_meta, view.run_id)
    if found is None or found.attempt != view.attempt or found.record.is_terminal:
        return False
    winner = ledger.read(done)
    if winner is None or winner.op != view.op or winner.state is None:
        return False
    return rewrite_attempt_record(
        fs,
        run_meta,
        run_id=view.run_id,
        attempt=view.attempt,
        change=attempt_record_change(
            winner.state, ledger_number=winner.n if winner.state is RunState.COMPLETE else None
        ),
    )
