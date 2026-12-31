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

"""The upgrade of a store written before the ledger to the layout `ledger-v1`.

The first writer that meets `schema.json` v2, or no `schema.json` beside a run, upgrades:

1. It scans `runs/` once.
2. It reads `schema.json` again; v3 means another upgrader finished.
3. It numbers each ended run of the old layout in `(completed_at, run_id)` order, the order
   the old fold applied them, with the token `upgrade:<run id>`.
4. It reads `schema.json` again, then writes an attempt marker for each run left open.
5. It numbers the fence run `ledger-upgrade` with the token `upgrade-fence`, which no
   `upgrade:<run id>` spells. Its v3 event refuses a v0.1.8 writer. It also persists the
   slots that spans overwritten in place have lost.
6. It writes a checkpoint at the head, removes every other manifest, and reads both back.
7. It reads `schema.json` again, then removes `active/` and `compact/`.
8. It swaps `schema.json` to v3 by compare-and-swap; a refused swap is another upgrader's.

Every step is create-if-absent by a fixed key or token, or compare-and-swap, so concurrent
upgraders converge and a crash leaves a store the next writer upgrades from step 1.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import json
import logging
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Final, cast

from firecube.core.controlplane._checkpoint import (
    CheckpointStore,
    Fold,
    ReadEvents,
    manifest_key,
    publish_hint,
    read_hint,
)
from firecube.core.controlplane._event_processor import apply_events
from firecube.core.controlplane._ledger import (
    LEGACY_ATTEMPT,
    REPLACES_INDEX_RANGES,
    LayoutMode,
    Ledger,
    LedgerEntry,
    attempt_record_change,
    footprint_of,
    layout_of,
    ledger_schema_bytes,
    list_markers,
    marker_uri,
    rewrite_attempt_record,
    run_dir_key,
    winners,
)
from firecube.core.controlplane._projection import _apply_overwrite_ranges_to_active_coverage
from firecube.core.controlplane._run_state import LedgerKind, RunRecord, RunState, classify_entry
from firecube.core.controlplane._wal_reader import RECORDED_PRODUCT_KEY, WalReader
from firecube.core.controlplane._wal_writer import _trimmed_record
from firecube.core.controlplane.ranges import normalize_index_ranges
from firecube.core.controlplane.types import (
    ACTIVE_DIRNAME,
    CHECKPOINT_DIRNAME,
    EVENT_RECORD_REPLACED,
    EVENT_RECORD_UPSERT,
    EVENT_REPLACEMENT_COMMITTED,
    EVENT_RUN_COMPLETED,
    EVENT_RUN_STARTED,
    RUNS_DIRNAME,
    SCHEMA_FILENAME,
    SCHEMA_VERSION,
    ChunkEvent,
)
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError, Message
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.filesystem.protocol import CompareDelete, ConditionalWrite, PreconditionFailed
from firecube.core.storage.uri import StorageUri

_log = logging.getLogger(__name__)

UPGRADE_TOKEN_PREFIX: Final = "upgrade:"
"""The token prefix of the entry of each run of the old layout, `upgrade:<run id>`."""
FENCE_RUN_ID: Final = "ledger-upgrade"
"""The run the upgrade numbers after the runs of the old layout."""
FENCE_TOKEN: Final = "upgrade-fence"
"""The token of the fence entry; it lacks the prefix's colon, so no run id spells it."""
FENCE_ATTEMPT: Final = "0" * 31 + "f"
"""The attempt of the fence run; fixed, so every upgrader writes the same keys."""
_COMPACT_DIRNAME: Final = "compact"
_KINDS: Final[Mapping[RunState, LedgerKind]] = {
    RunState.COMPLETE: LedgerKind.COMPLETE,
    RunState.FAILED: LedgerKind.FAILED,
    RunState.ABANDONED: LedgerKind.ABANDON,
}


def _is_upgrade_op(op: str) -> bool:
    """Tell whether `op` is the token of an entry the upgrade numbers."""
    return op == FENCE_TOKEN or op.startswith(UPGRADE_TOKEN_PREFIX)


def fence_run_id(old_runs: set[str]) -> str:
    """Return the fence's run id: `ledger-upgrade`, or `ledger-upgrade-<k>` when a run is so named.

    Every upgrader of the same runs picks the same id, so they write the same keys.
    """
    if FENCE_RUN_ID not in old_runs:
        return FENCE_RUN_ID
    k = 2
    while f"{FENCE_RUN_ID}-{k}" in old_runs:
        k += 1
    return f"{FENCE_RUN_ID}-{k}"


class _ForeignEntryError(Exception):
    """The ledger holds an entry that no upgrade numbered."""


@dataclass(slots=True)
class _OldRun:
    """One run of the old layout as the scan found it."""

    run_id: str
    entry: dict[str, Any]
    record: RunRecord
    segments: tuple[str, ...] = ()
    events: list[dict[str, Any]] | None = None


class LegacyUpgrade:
    """One upgrader of one store, from the scan to the swap of `schema.json`.

    Args:
        fs: The driver of the store; it must offer conditional writes.
        control: The store's `.firecube/` as the driver addresses it.
        product: The product label.
        reader: The run reader of the store.
        first: The bytes of `schema.json` the writer read first, or None when it had none.
        check_label: Refuses another product's label, or stamps the store, given the labels
            the scanned run records name; the upgrade calls it before its first write.
        read_entry_events: Reads the events an entry puts in effect, for a run not read here.
        run_uri: Returns the canonical URI of a run directory, for the fence's `run.json`.
        run_stale_threshold_s: The stale threshold the fence's `run.json` records.
    """

    def __init__(
        self,
        *,
        fs: StorageFilesystemFull,
        control: StorageUri,
        product: str,
        reader: WalReader,
        first: bytes | None,
        check_label: Callable[[set[str]], object],
        read_entry_events: ReadEvents,
        run_uri: Callable[[str], str],
        run_stale_threshold_s: int,
    ) -> None:
        self._fs = fs
        self._writes = cast(ConditionalWrite, fs)
        self._control = control
        self._product = product
        self._reader = reader
        self._first = first
        self._check_label = check_label
        self._read_entry_events = read_entry_events
        self._run_uri = run_uri
        self._threshold = int(run_stale_threshold_s)
        self._events: dict[tuple[str, tuple[str, ...]], list[dict[str, Any]]] = {}
        self._by_op: dict[str, LedgerEntry] = {}
        # The run entry of each ended run of the old layout, as the scan read it.
        self._records: dict[str, Mapping[str, Any]] = {}
        self._validator: str | None = None
        self._fence_run = FENCE_RUN_ID

    def run(self) -> None:
        """Upgrade the store, or stop where another upgrader finished first.

        Raises:
            ControlPlaneCorruptionError: A run cannot be read, or the ledger holds entries a
                store of the old layout cannot hold. `schema.json` stays as it was.
            ManifestError: `schema.json` changed to something other than the ledger layout
                while the upgrade ran; nothing more is written.
        """
        entries, unreadable, pending = self._reader.scan_run_entries(self._product)
        if unreadable:
            listed = ", ".join(f"{run_id} ({error})" for run_id, error in unreadable)
            raise ControlPlaneCorruptionError(
                Message(
                    "The runs of {product} cannot all be read, so its control plane is not "
                    "upgraded to the ledger and nothing is written: {runs}",
                    product=self._product,
                    runs=listed,
                )
            )
        if self._finished_elsewhere():
            return
        # The labels the scanned records name: the label check lists no run again.
        self._check_label(
            {str(entry.get(RECORDED_PRODUCT_KEY, self._product)) for entry in entries}
        )
        old = [
            _OldRun(str(entry.get("run_id", "")), entry, classify_entry(entry))
            for entry in entries
            if not isinstance(entry.get("attempt"), str)
        ]
        self._fence_run = fence_run_id({run.run_id for run in old})
        ended = sorted(
            (run for run in old if run.record.state in _KINDS),
            key=lambda run: (run.record.completed_at or 0.0, run.run_id),
        )
        ledger = Ledger(self._fs, self._control)
        self._records.update((run.run_id, run.entry) for run in ended)
        numbered = self._number(ledger, ended)
        if numbered is None or self._finished_elsewhere():
            return
        self._mark_open_runs(
            [run for run in old if run.record.state not in _KINDS], numbered, pending
        )
        if old:
            fenced = self._fence(ledger, numbered, ended)
            if fenced is None:
                return
            self._checkpoint(ledger, fenced)
        if self._finished_elsewhere():
            return
        self._remove_old_directory(ACTIVE_DIRNAME)
        self._remove_old_directory(_COMPACT_DIRNAME)
        self._swap()
        _log.debug(
            "Upgraded the control plane of %s to the ledger: %d runs numbered",
            self._product,
            len(ended),
        )

    # --- schema.json --------------------------------------------------------------------------

    def _schema_uri(self) -> StorageUri:
        return self._control.join(SCHEMA_FILENAME)

    def _finished_elsewhere(self) -> bool:
        """Read `schema.json` again: True when it names the ledger, so another upgrader finished.

        An unchanged document keeps its validator for the swap.

        Raises:
            ManifestError: It holds other bytes than the first read and names no ledger.
        """
        try:
            raw, validator = self._writes.read_snapshot(self._schema_uri())
            found: bytes | None = bytes(raw)
        except FileNotFoundError:
            found, validator = None, None
        if found is not None and layout_of(found) is LayoutMode.LEDGER:
            return True
        if found != self._first:
            raise ManifestError(
                Message(
                    "The schema.json of {product} changed while its control plane was upgraded "
                    "to the ledger, so the upgrade stops and writes nothing more. Run the "
                    "command again.",
                    product=self._product,
                )
            )
        self._validator = validator
        return False

    def _swap(self) -> None:
        """Replace `schema.json` with v3 by compare-and-swap; another upgrader's v3 is success."""
        uri = self._schema_uri()
        validator = self._validator
        try:
            if validator is None:
                self._writes.create_if_absent(uri, ledger_schema_bytes())
            else:
                self._writes.compare_replace(uri, validator, ledger_schema_bytes())
        except (FileExistsError, PreconditionFailed):
            if self._finished_elsewhere() is not True:
                raise ManifestError(
                    Message(
                        "The schema.json of {product} changed under the upgrade's swap and names "
                        "no ledger; run the command again.",
                        product=self._product,
                    )
                ) from None

    # --- step 3: number the ended runs ----------------------------------------------------------

    def _number(self, ledger: Ledger, ended: list[_OldRun]) -> list[LedgerEntry] | None:
        """Number every ended run of the old layout once; None when another upgrader finished."""
        known = ledger.entries()
        self._by_op = {entry.op: entry for entry in known}
        if any(not _is_upgrade_op(entry.op) for entry in known):
            return self._stopped_by_another_writer()
        if FENCE_TOKEN in self._by_op:
            self._check_fence(self._by_op[FENCE_TOKEN])
        found = list(known)
        base = known[-1].n if known else 0
        following = base + 1
        for run in ended:
            self._load(run)
            token = f"{UPGRADE_TOKEN_PREFIX}{run.run_id}"
            if token in self._by_op:
                continue
            if FENCE_TOKEN in self._by_op:
                raise self._diverged(run.run_id)
            try:
                entry = ledger.append(
                    self._entry_document(run, token, base),
                    first=following,
                    refused=lambda entry, run=run: self._refused(entry, run.run_id),
                )
            except _ForeignEntryError:
                return self._stopped_by_another_writer()
            self._by_op[entry.op] = entry
            found.append(entry)
            following = entry.n + 1
        return sorted({entry.n: entry for entry in found}.values(), key=lambda entry: entry.n)

    def _refused(self, entry: LedgerEntry, run_id: str) -> None:
        """Take note of an entry another writer numbered where this upgrader numbered `run_id`."""
        self._by_op[entry.op] = entry
        if not _is_upgrade_op(entry.op):
            raise _ForeignEntryError(entry.n)
        if entry.op == FENCE_TOKEN:
            self._check_fence(entry)
            raise self._diverged(run_id)

    def _check_fence(self, entry: LedgerEntry) -> None:
        """Refuse an entry with the fence's token that is not the fence of these runs.

        Raises:
            ControlPlaneCorruptionError: Its kind, run id or attempt is another.
        """
        if (entry.kind, entry.run_id, entry.attempt) == (
            LedgerKind.MAINTENANCE,
            self._fence_run,
            FENCE_ATTEMPT,
        ):
            return
        raise ControlPlaneCorruptionError(
            Message(
                "Ledger entry {n} of {product} carries the token of the upgrade's fence but "
                "records {kind} of run {run_id}, so the control plane is not upgraded and "
                "nothing more is written.",
                n=entry.n,
                product=self._product,
                kind=entry.kind.value,
                run_id=entry.run_id,
            )
        )

    def _stopped_by_another_writer(self) -> None:
        """Stop at an entry of the new layout: another upgrader must have finished.

        Raises:
            ControlPlaneCorruptionError: `schema.json` still names the old layout.
        """
        if self._finished_elsewhere() is True:
            return None
        raise ControlPlaneCorruptionError(
            Message(
                "The ledger of {product} holds entries of runs of the ledger layout while its "
                "schema.json does not name that layout, so its control plane is not upgraded "
                "and nothing is written.",
                product=self._product,
            )
        )

    def _diverged(self, run_id: str) -> ControlPlaneCorruptionError:
        """Build the refusal for run `run_id`, which ended after the fence of the upgrade."""
        return ControlPlaneCorruptionError(
            Message(
                "The upgrade of {product} was interrupted after its fence, and run {run_id} of "
                "an older release ended after that. The schema.json still names the old layout. "
                "Do not repeat the command. Follow the recovery on the page "
                "docs/operations/recover/recover-interrupted-upgrade.md.",
                product=self._product,
                run_id=run_id,
            )
        )

    def _load(self, run: _OldRun) -> None:
        """List the run's segments; read the events of a complete run."""
        run_dir = StorageUri.parse(str(run.entry["run_dir"]))
        try:
            names = _names(self._fs, run_dir)
        except FileNotFoundError:
            names = []
        run.segments = tuple(sorted(name for name in names if name.endswith(".jsonl")))
        if run.record.state is not RunState.COMPLETE:
            return
        events, damage = self._reader.replay_run(
            self._product,
            {
                "run_dir": run_dir.to_str(),
                "run_id": run.run_id,
                "status": RunState.COMPLETE.value,
                "segments": list(run.segments),
            },
        )
        if damage is None:
            run.events = events
            self._events[(run.run_id, run.segments)] = events

    def _entry_document(self, run: _OldRun, token: str, base: int) -> dict[str, Any]:
        kind = _KINDS[run.record.state]
        footprint: dict[str, list[list[int]]] | None = {}
        if kind is LedgerKind.COMPLETE:
            footprint = None if run.events is None else _footprint(run.run_id, run.events)
        return {
            "kind": kind.value,
            "op": token,
            "run_id": run.run_id,
            "attempt": None,
            "seen": None,
            "base": base,
            "footprint": footprint,
            "run": {"dir": run_dir_key(run.run_id), "segments": list(run.segments)},
            "producer": None,
            "replans": 0,
        }

    # --- step 4: the markers of open runs -------------------------------------------------------

    def _mark_open_runs(
        self, open_runs: list[_OldRun], numbered: list[LedgerEntry], pending: list[str]
    ) -> None:
        """Write a marker for each open run of the old layout that has no terminal entry.

        `hb` is the record's `updated_at`, so the run stays as stale as its record says. A
        directory whose `run.json` is still empty is a start in progress that turns damaged
        later; it gets a marker with `hb` now.

        Raises:
            OSError: `attempts/` cannot be listed; nothing is marked.
        """
        listed = set(list_markers(self._fs, self._control))
        ended = winners(numbered)
        beats = [(run.run_id, run.record.updated_at) for run in open_runs]
        runs = self._control.join(RUNS_DIRNAME)
        beats += [
            (run_id, time.time())
            for run_id in pending
            if self._fs.exists(runs.join(*run_id.split("/"), "run.json"))
        ]
        for run_id, heartbeat in beats:
            key = (run_id, LEGACY_ATTEMPT)
            if key in listed or key in ended:
                continue
            document = {
                "run_id": run_id,
                "attempt": LEGACY_ATTEMPT,
                "hb": heartbeat,
                "seen": None,
                "op": None,
                "tomb": False,
            }
            with contextlib.suppress(FileExistsError):
                self._writes.create_if_absent(
                    marker_uri(self._control, run_id, LEGACY_ATTEMPT), _encode(document)
                )

    # --- step 5: the fence ----------------------------------------------------------------------

    def _fence(
        self, ledger: Ledger, numbered: list[LedgerEntry], ended: list[_OldRun]
    ) -> list[LedgerEntry] | None:
        """Number the fence run after every old entry; None when another writer finished first."""
        if FENCE_TOKEN in self._by_op:
            self._check_fence(self._by_op[FENCE_TOKEN])
            return numbered
        trims = self._trims(ended)
        segment = f"events-{FENCE_ATTEMPT}-00000.jsonl"
        run_dir = self._control.join(RUNS_DIRNAME, self._fence_run)
        events = self._fence_events(trims)
        data = "".join(f"{json.dumps(e, separators=(',', ':'))}\n" for e in events).encode()
        try:
            self._writes.create_if_absent(run_dir.join(segment), data)
            self._events[(self._fence_run, (segment,))] = events
        except FileExistsError:
            pass  # an earlier upgrader wrote it from the same runs: its events stand
        with contextlib.suppress(FileExistsError):
            self._writes.create_if_absent(run_dir.join("run.json"), _encode(self._fence_record()))
        extents: dict[str, list[list[int]]] = {}
        for record, _left in trims:
            group, whole = _span_ranges(record)
            extents.setdefault(group, []).extend(whole)
        document = {
            "kind": LedgerKind.MAINTENANCE.value,
            "op": FENCE_TOKEN,
            "run_id": self._fence_run,
            "attempt": FENCE_ATTEMPT,
            "seen": None,
            "base": numbered[-1].n if numbered else 0,
            "footprint": footprint_of(extents),
            "run": {"dir": run_dir_key(self._fence_run), "segments": [segment]},
            "producer": None,
            "replans": 0,
        }
        following = (numbered[-1].n if numbered else 0) + 1
        try:
            fence = ledger.append(document, first=following, refused=self._refused_at_fence)
        except _ForeignEntryError:
            return self._stopped_by_another_writer()
        self._check_fence(fence)  # a refused create read back with the own token
        try:
            rewrite_attempt_record(
                self._fs,
                run_dir.join("run.json"),
                run_id=self._fence_run,
                attempt=FENCE_ATTEMPT,
                change=attempt_record_change(RunState.COMPLETE, ledger_number=fence.n),
            )
        except Exception as exc:  # the entry decides; run.json only follows it
            _log.warning("The run.json of the fence run of %s lags: %s", self._product, exc)
        return [*numbered, fence]

    def _refused_at_fence(self, entry: LedgerEntry) -> None:
        self._by_op[entry.op] = entry
        if not _is_upgrade_op(entry.op):
            raise _ForeignEntryError(entry.n)
        raise self._diverged(entry.run_id)

    def _trims(self, ended: list[_OldRun]) -> list[tuple[dict[str, Any], list[list[int]]]]:
        """Return each active span that an overwrite shrinks, with the slots it keeps.

        The old runs fold in their order; the overwrites are subtracted from a copy. A span
        whose slots the subtraction changed is returned with the inclusive ranges left.
        """
        state: dict[str, dict[str, Any]] = {}
        for run in ended:
            if run.record.state is not RunState.COMPLETE:
                continue
            if run.events is None:
                _log.warning(
                    "Run %s of %s has damaged segments, so no overwritten slots are persisted",
                    run.run_id,
                    self._product,
                )
                return []
            apply_events(state, run.events, _log)
        projected = _apply_overwrite_ranges_to_active_coverage(copy.deepcopy(state))
        trims: list[tuple[dict[str, Any], list[list[int]]]] = []
        for key, record in state.items():
            if record.get("type") != "span" or record.get("status") != "active":
                continue
            _group, before = _span_ranges(record)
            _group, after = _span_ranges(projected[key])
            if after != before:
                trims.append((record, after))
        return trims

    def _fence_events(
        self, trims: list[tuple[dict[str, Any], list[list[int]]]]
    ) -> list[dict[str, Any]]:
        now = time.time()
        meta = {"operation": "ledger_upgrade", "run_id": FENCE_RUN_ID}
        run_record = {
            "key": f"run_{self._fence_run}",
            "type": "run",
            "size": 0,
            "timestamp": now,
            "meta": meta,
            "run": {"output_path": self._run_uri(self._fence_run), "output_format": "control"},
            "schema_version": SCHEMA_VERSION,
        }
        records = [(EVENT_RUN_STARTED, {**run_record, "status": RunState.STARTED.value})]
        records += [(EVENT_RECORD_UPSERT, _trimmed_record(record, left)) for record, left in trims]
        records.append((EVENT_RUN_COMPLETED, {**run_record, "status": RunState.COMPLETE.value}))
        return [
            ChunkEvent(
                event_id=f"{self._fence_run}:00000:{index:06d}",
                event_type=event_type,
                product=self._product,
                run_id=self._fence_run,
                timestamp=now,
                record=record,
                meta=dict(record.get("meta") or {}),
            ).to_dict()
            for index, (event_type, record) in enumerate(records)
        ]

    def _fence_record(self) -> dict[str, Any]:
        now = time.time()
        return {
            "schema_version": SCHEMA_VERSION,
            "product": self._product,
            "run_id": self._fence_run,
            "status": RunState.STARTED.value,
            "parts": 1,
            "events": 0,
            "started_at": now,
            "updated_at": now,
            "run_uri": self._run_uri(self._fence_run),
            "run_stale_threshold_s": self._threshold,
            "attempt": FENCE_ATTEMPT,
        }

    # --- step 6: the checkpoint -----------------------------------------------------------------

    def _checkpoint(self, ledger: Ledger, numbered: list[LedgerEntry]) -> None:
        """Write the checkpoint at the head, folded from no base, and make sure it alone stands.

        The fold builds run summaries from the records of the ended runs that the scan read,
        and reads nothing more. So every upgrader of the same runs folds the same bytes. The
        fence run gets no summary: an upgrader that finds the fence numbered holds no record of it.
        A store of the old layout holds no checkpoint of its own. A manifest of another number
        is removed; one at the head with other bytes is replaced by compare-and-swap, and one
        with the same bytes, as a crashed upgrader of the same runs leaves it, is kept. A fold
        or block write that fails is a warning: every manifest is removed and readers replay.

        Raises:
            ControlPlaneCorruptionError: The manifest at the head or the hint names other bytes
                after the write; `schema.json` stays and the next writer upgrades again.
            OSError: The manifests cannot be listed; `schema.json` stays.
        """
        if not numbered:
            return
        head = numbered[-1].n
        store = CheckpointStore(self._fs, self._control)
        manifest: bytes | None = None
        try:
            fold = Fold(
                store,
                None,
                read_entry={entry.n: entry for entry in numbered}.get,
                read_run=self._records.get,
            )
            fold.fold(numbered, self._entry_events)
            manifest, objects = fold.result()
            for key, data in sorted(objects.items()):
                store.put(key, data)
        except Exception as exc:
            manifest = None
            _log.warning(
                "No checkpoint written by the upgrade of %s; readers replay the ledger: %s",
                self._product,
                exc,
            )
        if self._finished_elsewhere():
            return  # the ledger layout is in effect: its checkpoints are not this upgrade's
        self._remove_other_manifests(keep=None if manifest is None else head)
        if manifest is None:
            return
        store.put(manifest_key(head), manifest)
        digest = hashlib.sha256(manifest).hexdigest()
        with contextlib.suppress(ManifestError):  # the check below decides
            publish_hint(
                self._fs, self._control, head, digest, anchored=lambda n: ledger.read(n) is not None
            )
        self._verify_checkpoint(ledger, store, head, manifest)

    def _remove_other_manifests(self, *, keep: int | None) -> None:
        """Remove every checkpoint manifest but the one of checkpoint `keep`, from one listing.

        Where the driver offers it, each is deleted only while it holds the bytes read.
        """
        directory = self._control.join(CHECKPOINT_DIRNAME, "manifests")
        try:
            found = self._fs.find(directory)
        except FileNotFoundError:
            return
        kept = None if keep is None else f"/{manifest_key(keep)}"
        conditional = CompareDelete in self._fs.capabilities()
        for uri in found:
            if kept is not None and uri.path.endswith(kept):
                continue
            if not conditional:
                with contextlib.suppress(FileNotFoundError):
                    self._fs.rm(uri, recursive=False)
                continue
            try:
                _raw, validator = self._writes.read_snapshot(uri)
            except FileNotFoundError:
                continue
            with contextlib.suppress(FileNotFoundError, PreconditionFailed):
                cast(CompareDelete, self._fs).compare_delete(uri, validator)

    def _verify_checkpoint(
        self, ledger: Ledger, store: CheckpointStore, head: int, manifest: bytes
    ) -> None:
        """Read back the manifest at the head and the hint; refuse when either names other bytes.

        A hint of a later checkpoint passes while the ledger holds its entry.

        Raises:
            ControlPlaneCorruptionError: The manifest or the hint does not name `manifest`.
        """
        try:
            stored: bytes | None = bytes(self._fs.read_bytes(store.uri(manifest_key(head))))
        except FileNotFoundError:
            stored = None
        hint = read_hint(self._fs, self._control)
        digest = hashlib.sha256(manifest).hexdigest()
        named = hint is not None and (
            (hint.n == head and hint.sha256 == digest)
            or (hint.n > head and ledger.read(hint.n) is not None)
        )
        if stored == manifest and named:
            return
        raise ControlPlaneCorruptionError(
            Message(
                "The checkpoint {n} of {product} holds other bytes than its upgrade wrote, so "
                "the control plane is not upgraded to the ledger and keeps its layout. Stop every "
                "other writer of the store, then run the command again.",
                n=head,
                product=self._product,
            )
        )

    def _entry_events(self, entry: LedgerEntry) -> list[dict[str, Any]]:
        found = self._events.get((entry.run_id, entry.segments))
        return found if found is not None else self._read_entry_events(entry)

    # --- step 7: the old directories ------------------------------------------------------------

    def _remove_old_directory(self, name: str) -> None:
        """Remove every name one listing of `name/` returns, then the directory once it is empty.

        A directory that keeps the guard file of conditional writes stays with it.

        Raises:
            OSError: The listing failed; nothing more is removed and `schema.json` stays.
        """
        directory = self._control.join(name)
        try:
            names = _names(self._fs, directory)
        except FileNotFoundError:
            return
        for child in names:
            with contextlib.suppress(FileNotFoundError):
                self._fs.rm(directory.join(child), recursive=False)
        with contextlib.suppress(FileNotFoundError):
            if not self._fs.find(directory, hidden=True):
                self._fs.rm(directory, recursive=True)


def _names(fs: StorageFilesystemFull, uri: StorageUri) -> list[str]:
    """Return the last path segment of each name one fresh listing of `uri` returns."""
    listed = cast(Any, fs).ls(uri, detail=False, refresh=True)
    found: list[str] = []
    for item in listed:
        name = item.get("name") if isinstance(item, dict) else item
        raw = name.path if isinstance(name, StorageUri) else str(name or "")
        found.append(raw.rstrip("/").rsplit("/", 1)[-1])
    return found


def _encode(document: Mapping[str, Any]) -> bytes:
    return json.dumps(document, separators=(",", ":"), sort_keys=True).encode("utf-8")


def _span_ranges(record: Mapping[str, Any]) -> tuple[str, list[list[int]]]:
    meta = record.get("meta")
    group = str((meta if isinstance(meta, dict) else {}).get("group", "") or "")
    payload = record.get("span")
    ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
    return group, normalize_index_ranges(ranges)


def _footprint(run_id: str, events: Iterable[Mapping[str, Any]]) -> dict[str, Any] | None:
    """The footprint of a complete old run; None when it replaced or overwrote earlier spans.

    Each span record counts its ranges, a copy of another run's span included, as a writer
    of the ledger counts them.
    """
    ranges: dict[str, list[list[int]]] = {}
    for event in events:
        event_type = str(event.get("event_type", "") or "")
        if event_type == EVENT_REPLACEMENT_COMMITTED:
            return None
        record = event.get("record")
        if not isinstance(record, dict) or record.get("type") != "span":
            continue
        meta = record.get("meta") if isinstance(record.get("meta"), dict) else {}
        assert isinstance(meta, dict)
        own = meta.get("run_id") == run_id and event_type != EVENT_RECORD_REPLACED
        declared = meta.get(REPLACES_INDEX_RANGES)
        if own and meta.get("overwrites_index_ranges") and not isinstance(declared, list):
            return None
        group, found = _span_ranges(record)
        ranges.setdefault(group, []).extend(found)
        if own and isinstance(declared, list):
            ranges[group].extend(normalize_index_ranges(declared))
    return footprint_of(ranges)
