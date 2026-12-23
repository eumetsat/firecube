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

"""WAL-backed repository for the `.firecube/` control-plane root."""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from firecube.core.controlplane._checkpoint import (
    CHECKPOINT_INTERVAL,
    LONG_TAIL,
    CheckpointDamageError,
    CheckpointStore,
    CheckpointWriter,
    LoadedState,
    Manifest,
    Scope,
    Summary,
    hint_uri,
    load_state,
    load_summary,
    manifest_key,
    read_hint,
    stale_hours,
)
from firecube.core.controlplane._event_processor import apply_events, record_to_chunk_info
from firecube.core.controlplane._helpers import (
    describe_control_plane as describe_control_plane,
)
from firecube.core.controlplane._helpers import (
    open_controlplane_fs_cached as _open_controlplane_fs_cached,
)
from firecube.core.controlplane._ledger import (
    ATTEMPT_STALE_S,
    LayoutMode,
    Ledger,
    LedgerRunWriter,
    MarkerView,
    describe_layout,
    layout_of,
    lists_a_run,
    read_layout,
    view_markers,
    winners,
)
from firecube.core.controlplane._paths import run_dir_for
from firecube.core.controlplane._projection import ManifestProjection
from firecube.core.controlplane._run_state import (
    LEDGER_WINDOW,
    RUN_ENTRY_NOT_A_DIRECTORY,
    UNREADABLE_RUN_SEGMENT,
    LedgerEntry,
    RunState,
    SegmentDigest,
    classify_entry,
    describe_damage,
)
from firecube.core.controlplane._upgrade import LegacyUpgrade
from firecube.core.controlplane._wal_reader import RunReadError, WalReader
from firecube.core.controlplane._wal_writer import ManifestWalWriter
from firecube.core.controlplane.claims import FilesystemClaimService
from firecube.core.controlplane.events import ConsolidatedTimeCoord, RunEventWriter
from firecube.core.controlplane.metrics import (
    record_wal_corruption,
    record_wal_snapshot_rebuild,
)
from firecube.core.controlplane.product_label import stamp_product_label
from firecube.core.controlplane.repo_utils import (
    deserialize_slot_group as _deserialize_slot_group,  # noqa: F401
)
from firecube.core.controlplane.repo_utils import (
    deserialize_slot_range as _deserialize_slot_range,  # noqa: F401
)
from firecube.core.controlplane.types import (
    CLAIMS_DIRNAME,
    CONTROL_DIRNAME,
    DEFAULT_RUN_STALE_THRESHOLD_S,
    EVENT_CONSOLIDATED_TIME_COORD,
    RUNS_DIRNAME,
    SCHEMA_FILENAME,
    TIME_COORD_CONSOLIDATION_RUN_ID,
    ClaimInfo,
    IndexEnsuredEvent,
    LayoutUnknownError,
    RunInfo,
    SpanCoverage,
    SpanInfo,
    WriteDomain,
)
from firecube.core.errors import (
    ControlPlaneCorruptionError,
    ManifestError,
    Message,
    Operation,
    Placeholder,
)
from firecube.core.filesystem import StorageFilesystem, StorageFilesystemFull
from firecube.core.filesystem.protocol import ConditionalWrite
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.session import _literal_delete
from firecube.core.storage.uri import StorageUri

log = logging.getLogger(__name__)

# The claim categories an attempt takes only after its run start, so while it holds a marker
# (the maintenance admission refuses on every marker); `acquire_claim` refuses such a claim
# once that marker is a tombstone or gone. The set equals `MARKER_COVERED_CATEGORIES` of
# `firecube.maintenance._run`.
_MARKER_COVERED_CATEGORIES = frozenset(
    {"zarr_region", "parquet_path", "zarr_append", "zarr_schema_global"}
)


class UnparseableSpanBoundsError(ManifestError):
    """A time-range filter met spans whose recorded bounds cannot be compared.

    Such spans (for example a ``360_day`` span ending on Feb 30) cannot be
    placed relative to a Gregorian time window, so the query refuses them
    instead of silently leaving them out of the result.

    Attributes:
        spans: One `(span key, time_min, time_max)` entry per refused span, with the
            bounds as recorded.
    """

    def __init__(self, spans: Iterable[tuple[str, str, str]]) -> None:
        """Build the error and its sentence from the refused spans.

        Args:
            spans: `(span key, time_min, time_max)` for each refused span.
        """
        self.spans = tuple(spans)
        rendered = "; ".join(
            f"{key} (time_min={time_min!r}, time_max={time_max!r})"
            for key, time_min, time_max in self.spans
        )
        super().__init__(
            f"Cannot apply a time-range filter: {len(self.spans)} span(s) have recorded bounds "
            f"that do not parse as dates in the proleptic Gregorian calendar: {rendered}. "
            "Nothing was filtered or deleted."
        )


@dataclass(frozen=True, slots=True)
class MarkedAttempt:
    """The terminal ledger entry of an attempt whose marker is still in place.

    Attributes:
        state: The state the entry gives the attempt: `complete`, `failed` or `abandoned`.
        entry: The number of that ledger entry.
        stale_after: Epoch seconds at which the marker goes stale: its last `hb` plus 120 s.
        stale_after_s: Seconds after its last `hb` that a marker goes stale.
    """

    state: str
    entry: int
    stale_after: float
    stale_after_s: int


@dataclass(slots=True)
class _LedgerView:
    """The ledger of one product at one head, and the checkpoint it starts from.

    Attributes:
        ledger: The ledger; it keeps the entries it read.
        head: The head it found.
        base: The checkpoint at or before the head, once `base_read` is True; None for none.
        base_read: True once `base` was looked up.
    """

    ledger: Ledger
    head: int
    base: Manifest | None = None
    base_read: bool = False


@dataclass(slots=True)
class _RunEntriesCache:
    entries_by_product: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    # Inside the scope every question about a product answers at one ledger head.
    ledger_views: dict[str, _LedgerView] = field(default_factory=dict)
    # Start times the dedupe of colliding spans read, by (product, run id), once per scope.
    started_at: dict[tuple[str, str], float | None] = field(default_factory=dict)
    # Products the scope found with no `schema.json`: they stay fresh for its questions.
    fresh: set[str] = field(default_factory=set)


def _owner_candidates(owner_id: str) -> list[str]:
    """Return each non-empty prefix of `owner_id` ending just before a `:`, then the id itself."""
    prefixes = [owner_id[:index] for index, char in enumerate(owner_id) if char == ":"]
    return [candidate for candidate in (*prefixes, owner_id) if candidate]


def _remove_tree_literally(
    fs: StorageFilesystemFull, root: StorageUri, delete: Callable[[StorageUri], None]
) -> None:
    """Remove every object below `root` by its literal key, then, on local storage, `root`.

    The listing takes `root` literally and only keys below it are deleted. A local
    directory left empty is removed bottom up, `root` last.
    """
    prefix = f"{root.path.rstrip('/')}/"
    for item in fs.find(root, hidden=True):
        if item.path.startswith(prefix):
            delete(item)
    if root.protocol == "file":
        for directory, _dirs, _files in os.walk(root.path, topdown=False):
            Path(directory).rmdir()


def abandon_needs_confirmation(run: RunInfo) -> bool:
    """Tell whether the printed abandon of `run` carries the confirmation flag: it has event segments."""
    return run.parts > 0


def abandon_hint(product_uri: str, run_id: str, *, confirm: bool) -> Message:
    """Return the line that names the abandon of one run; `confirm` adds the confirmation flag.

    With `confirm` the `Operation` sets the confirmation, so the CLI prints the flag once.
    A run that needs none gets a command without it.
    """
    abandon = Operation(
        "abandon_run",
        target=product_uri,
        run_id=run_id,
        reason=Placeholder('"<reason>"'),
        yes_i_really_mean_it=confirm,
    )
    if not confirm:
        return Message(
            "\nTo give up run {run_id}, abandon it:\n  {abandon}", run_id=run_id, abandon=abandon
        )
    return Message(
        "\nTo give up run {run_id}, abandon it. It has event segments, so the "
        "command carries the confirmation:\n  {abandon}",
        run_id=run_id,
        abandon=abandon,
    )


@dataclass(frozen=True, slots=True)
class ClaimOwner:
    """Recorded runs among the candidate run ids of one claim owner id.

    Attributes:
        owner_id: The claim's owner id.
        runs: Every candidate recorded as a run of the product, shortest id first.
    """

    owner_id: str
    runs: tuple[RunInfo, ...]

    @property
    def run(self) -> RunInfo | None:
        """Return the owner run when exactly one candidate is recorded, else None."""
        return self.runs[0] if len(self.runs) == 1 else None

    @property
    def ambiguous(self) -> bool:
        """Return True when two or more candidates are recorded runs."""
        return len(self.runs) > 1


class _ControlRootResolver:
    """Derive product and `.firecube/` control-plane paths from the configured output base."""

    def __init__(
        self,
        repo: ManifestRepository,
        base_uri: StorageUri,
        fs: StorageFilesystem,
    ) -> None:
        self._repo = repo
        self.base_uri = base_uri
        self._fs = fs

    def product_root(self, product: str) -> tuple[StorageUri, StorageUri]:
        """Return (filesystem_uri, canonical_uri) for a product root directory."""
        product = str(product or "").strip("/")
        if not product:
            raise ManifestError("product must be non-empty")
        from firecube.core.product import ensure_product_uri

        if product == self._repo.binding.identity.product_name:
            product_uri = self._repo.binding.identity.product_uri
        else:
            product_uri = StorageUri.parse(ensure_product_uri(self.base_uri.to_str(), product))
        _fs, product_fs_uri = self._repo._get_fs(product_uri)
        return product_fs_uri, product_uri

    def __call__(self, product: str) -> tuple[StorageUri, StorageUri]:
        product_fs_uri, product_uri = self.product_root(product)
        return product_fs_uri.join(CONTROL_DIRNAME), product_uri.join(CONTROL_DIRNAME)


class ManifestRepository:
    def __init__(
        self,
        binding: StorageBinding,
        workspace: Path | None,
        *,
        filesystem: StorageFilesystem | None = None,
        run_stale_threshold_s: int = DEFAULT_RUN_STALE_THRESHOLD_S,
    ):
        self.binding = binding
        self.workspace = workspace
        self._base_uri: StorageUri = binding.identity.product_uri.parent()
        self.storage_config = self._storage_config_from_binding(binding)
        self.workspace = workspace
        self.run_stale_threshold_s = int(run_stale_threshold_s)
        self._filesystem = filesystem
        self._fs_cache: dict[tuple, StorageFilesystem] = {}
        # A read scope belongs to the thread that opened it: another thread reads fresh.
        self._scopes = threading.local()
        self.log = logging.getLogger(f"{__name__}.ManifestRepository")
        self._writers: dict[tuple[str, str], RunEventWriter] = {}
        # The layout each product's `schema.json` named, once it named one (see `_ledger`).
        self._layouts: dict[str, LayoutMode] = {}
        self._resolver: _ControlRootResolver | None = None
        self._fs: Any | None = None
        self.claims: FilesystemClaimService | None = None
        self._wal_reader: WalReader | None = None
        self._binding_key: str | None = self._binding_key_for(binding)
        self._wal_writer = ManifestWalWriter(self)
        self._projection = ManifestProjection(self)

    @property
    def base_uri(self) -> str:
        return self._base_uri.to_str()

    @property
    def _run_entries_cache(self) -> _RunEntriesCache | None:
        """The read scope this thread opened, or None."""
        return getattr(self._scopes, "cache", None)

    @_run_entries_cache.setter
    def _run_entries_cache(self, cache: _RunEntriesCache | None) -> None:
        self._scopes.cache = cache

    @contextmanager
    def read_scope(self) -> Generator[None, None, None]:
        """Answer the reads of the block at one ledger head; an open scope serves it."""
        if self._run_entries_cache is not None:
            yield
            return
        with self.run_entries_cache_scope():
            yield

    @contextmanager
    def run_entries_cache_scope(self) -> Generator[None, None, None]:
        prev = self._run_entries_cache
        self._run_entries_cache = _RunEntriesCache()
        try:
            yield
        finally:
            self._run_entries_cache = prev

    def record_run_started(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> None:
        self._wal_writer.record_run_started(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=size,
            meta=meta,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def record_run_terminal(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        status: str,
        error: str | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> None:
        self._wal_writer.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=size,
            meta=meta,
            status=status,
            error=error,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def record_run_started_with_replacement(
        self, *, product: str, run_id: str, replaces: list[str]
    ) -> None:
        self._wal_writer.record_run_started_with_replacement(
            product=product, run_id=run_id, replaces=replaces
        )

    def record_maintenance_started(
        self, *, product: str, run_id: str, op: str, scope_meta: dict[str, Any] | None = None
    ) -> None:
        self._wal_writer.record_maintenance_started(
            product=product, run_id=run_id, op=op, scope_meta=scope_meta
        )

    def record_maintenance_completed(
        self, *, product: str, run_id: str, op: str, scope_meta: dict[str, Any] | None = None
    ) -> None:
        self._wal_writer.record_maintenance_completed(
            product=product, run_id=run_id, op=op, scope_meta=scope_meta
        )

    def record_maintenance_failed(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
        error: str,
    ) -> None:
        self._wal_writer.record_maintenance_failed(
            product=product, run_id=run_id, op=op, scope_meta=scope_meta, error=error
        )

    def record_replacement_committed(
        self, *, product: str, run_id: str, replacing_run_id: str, replaced_span_keys: list[str]
    ) -> None:
        self._wal_writer.record_replacement_committed(
            product=product,
            run_id=run_id,
            replacing_run_id=replacing_run_id,
            replaced_span_keys=replaced_span_keys,
        )

    def record_span_event(
        self,
        *,
        product: str,
        run_id: str,
        batch_id: str,
        group: str,
        status: str,
        reason: str | None = None,
        coverage: SpanCoverage | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        self._wal_writer.record_span_event(
            product=product,
            run_id=run_id,
            batch_id=batch_id,
            group=group,
            status=status,
            reason=reason,
            coverage=coverage,
            meta=meta,
        )

    def record_schema_verification_event(
        self,
        *,
        product: str,
        run_id: str,
        group: str,
        plugin: str,
        schema_hash: str,
        verified_at: str,
        expected_time_count: int,
        meta: dict[str, Any] | None = None,
    ) -> None:
        self._wal_writer.record_schema_verification_event(
            product=product,
            run_id=run_id,
            group=group,
            plugin=plugin,
            schema_hash=schema_hash,
            verified_at=verified_at,
            expected_time_count=expected_time_count,
            meta=meta,
        )

    def record_index_ensured_event(self, event: IndexEnsuredEvent) -> None:
        self._wal_writer.record_index_ensured_event(event)

    def record_time_coord_consolidation(self, event: ConsolidatedTimeCoord) -> None:
        self._wal_writer.record_time_coord_consolidation(
            product=self.binding.identity.product_name,
            event=event,
        )

    def list_time_coord_consolidations(self, *, product: str) -> list[ConsolidatedTimeCoord]:
        self._ensure_bound()
        assert self._wal_reader is not None and self._resolver is not None
        run_dir, run_uri = run_dir_for(self._resolver, product, TIME_COORD_CONSOLIDATION_RUN_ID)
        run_entry = self._wal_reader.read_run_entry(
            product=product,
            run_dir=run_dir,
            run_uri=run_uri,
            run_id=TIME_COORD_CONSOLIDATION_RUN_ID,
        )
        if run_entry is None:
            return []
        events: list[ConsolidatedTimeCoord] = []
        for raw_event in self._read_run_events(product, run_entry):
            if raw_event.get("event_type") != EVENT_CONSOLIDATED_TIME_COORD:
                continue
            try:
                events.append(ConsolidatedTimeCoord.from_dict(raw_event.get("record", {})))
            except ValueError:
                self.log.warning(
                    "Skipping malformed consolidated time coord event for run %s: %s",
                    raw_event.get("run_id", "<unknown>"),
                    repr(raw_event)[:200],
                )
        return events

    def record_slot_index_model_event(
        self,
        *,
        product: str,
        run_id: str,
        event_type: str,
        identity_hash: str,
        model_name: str,
        group: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        self._wal_writer.record_slot_index_model_event(
            product=product,
            run_id=run_id,
            event_type=event_type,
            identity_hash=identity_hash,
            model_name=model_name,
            group=group,
            meta=meta,
        )

    def discover_manifests(self) -> list[str]:
        return self._projection.discover_manifests()

    def parse_manifest(self, manifest_uri: str) -> Generator[SpanInfo, None, None]:
        yield from self._projection.parse_manifest(manifest_uri)

    def list_runs(self, *, product: str, status: str | None = None) -> list[RunInfo]:
        """List the runs of the product, of one `status` when it is given.

        On a ledger store a started run's age is the newest `hb` of its attempt markers, as
        `unfinished_runs` reads it; a run without a marker keeps its `run.json` age.
        """
        runs = self._projection.list_runs(product=product, status=status)
        started = RunState.STARTED.value
        if self._layout(product) is not LayoutMode.LEDGER or all(
            run.status != started for run in runs
        ):
            return runs
        heartbeats: dict[str, float] = {}
        for view in self.attempt_markers(product):
            heartbeats[view.run_id] = max(
                view.heartbeat, heartbeats.get(view.run_id, view.heartbeat)
            )
        return [
            replace(
                run,
                updated_at=heartbeats[run.run_id],
                stale_threshold_s=int(ATTEMPT_STALE_S),
            )
            if run.status == started and run.run_id in heartbeats
            else run
            for run in runs
        ]

    def list_stale_runs(self, *, product: str) -> list[RunInfo]:
        return [run for run in self.unfinished_runs_strict(product=product) if run.stale]

    def scan_runs(self, *, product: str) -> tuple[list[RunInfo], list[tuple[str, str]]]:
        """Read every run of the product from fresh listings, bypassing the run-entry cache.

        A failed runs/ listing raises. Returns the readable runs and `(run_id, error)` for
        each run that cannot be read. See `WalReader.scan_run_entries`.
        """
        self._ensure_bound()
        assert self._wal_reader is not None
        entries, unreadable, _pending = self._wal_reader.scan_run_entries(product)
        return [self._run_info_from_entry(product, entry) for entry in entries], unreadable

    def list_run_ids(self, *, product: str) -> set[str]:
        """Return the names under `runs/` from one fresh listing, reading no run record.

        An absent `runs/` lists as no ids. Any other listing error raises. A name may hold
        no run yet, so a returned id does not prove a recorded run.
        """
        self._ensure_bound()
        assert self._resolver is not None
        control_path, _control_uri = self._resolver(product)
        runs_dir = control_path.join(RUNS_DIRNAME)
        try:
            listed = cast(Any, self._fs).ls(runs_dir, detail=False, refresh=True)
        except FileNotFoundError:
            return set()
        prefix = f"{runs_dir.path.rstrip('/')}/"
        run_ids: set[str] = set()
        for item in listed:
            path = self._entry_to_uri(item, runs_dir).path.rstrip("/")
            run_ids.add(path[len(prefix) :] if path.startswith(prefix) else path.lstrip("/"))
        return run_ids

    def unfinished_runs(
        self, *, product: str, upgrade: bool = False
    ) -> tuple[list[RunInfo], list[tuple[str, str]]]:
        """Answer "is any run unfinished or damaged?".

        Returns the started and damaged runs, and `(run_id, error)` for each run storage
        could not read. In the ledger layout the attempt markers answer (see
        `_unfinished_from_markers`); a store written before it gets the full scan of `runs/`.
        A writer passes `upgrade`, which upgrades a store written before the ledger first
        (`open_for_writing`). A full scan that cannot list `runs/` raises the driver's error.
        """
        self._ensure_bound()
        if upgrade:
            self.open_for_writing(product)
        assert self._wal_reader is not None
        if self._layout(product) is LayoutMode.LEDGER:
            answer = self._unfinished_from_markers(product)
            if answer is not None:
                return answer
        entries, unreadable, _pending = self._wal_reader.scan_run_entries(product)
        unfinished = [entry for entry in entries if not classify_entry(entry).is_terminal]
        runs = [self._run_info_from_entry(product, entry) for entry in unfinished]
        return runs, list(unreadable)

    def _unfinished_from_markers(
        self, product: str
    ) -> tuple[list[RunInfo], list[tuple[str, str]]] | None:
        """Answer from one listing of `attempts/`; None when the full scan must answer.

        A marker's run is unfinished while the marker is a tombstone, names an attempt that
        `run.json` does not record as ended, or sits beside a damaged record. Its age is the
        marker's `hb`, stale after 120 s. A failed listing, or a run whose `run.json` cannot
        be read, gets the full scan.
        """
        assert self._wal_reader is not None and self._resolver is not None
        fs, control = self._control_fs(product)
        try:
            views = view_markers(fs, control)
        except Exception:
            self.log.warning("Attempt markers of %s not listed; scanning every run", product)
            return None
        by_run: dict[str, list[MarkerView]] = {}
        for view in views:
            by_run.setdefault(view.run_id, []).append(view)
        runs: list[RunInfo] = []
        for run_id, found in sorted(by_run.items()):
            try:
                run_dir, run_uri = run_dir_for(self._resolver, product, run_id)
                entry = self._wal_reader.read_fresh_run_entry(
                    product=product, run_dir=run_dir, run_uri=run_uri, run_id=run_id
                )
            except (RunReadError, ValueError):
                self.log.warning(
                    "Marked run %s of %s not read; scanning every run", run_id, product
                )
                return None
            info = self._unfinished_attempt(product, run_id, entry, found)
            if info is not None:
                runs.append(info)
        return runs, []

    def _unfinished_attempt(
        self,
        product: str,
        run_id: str,
        entry: dict[str, Any] | None,
        views: list[MarkerView],
    ) -> RunInfo | None:
        """The unfinished run the markers of one run id show, or None when every attempt ended."""
        record = classify_entry(entry) if entry is not None else None
        named = entry.get("attempt") if entry is not None and record is not None else None
        live = [
            view
            for view in views
            if view.tomb
            or record is None
            or record.is_damaged
            or view.attempt != named
            or not record.is_terminal
        ]
        if not live:
            return None
        base = entry if entry is not None else {"run_id": run_id, "status": RunState.STARTED.value}
        heartbeat = max(view.heartbeat for view in live)
        info = self._run_info_from_entry(product, {**base, "run_id": run_id})
        if info.is_damaged:
            return info
        return replace(info, updated_at=heartbeat, stale_threshold_s=int(ATTEMPT_STALE_S))

    def attempt_markers(self, product: str) -> list[MarkerView]:
        """List the attempt markers of the product and read each; a listing error raises."""
        fs, control = self._control_fs(product)
        return view_markers(fs, control)

    def marked_attempt(self, product: str, run_id: str) -> MarkedAttempt | None:
        """Find the terminal entry that decided an attempt of `run_id` whose marker remains.

        It reads the markers of the product and, for a marker that carries a commit token, the
        ledger entries after its `seen`; it reads no run record. Every marker of the run must
        carry a token whose entry won its attempt; the newest marker's entry is returned.
        Returns None for a store of another layout, when any marker lacks such an entry, or
        when a read fails (the failure is logged).
        """
        try:
            if self._layout(product) is not LayoutMode.LEDGER:
                return None
            ledger = self.ledger(product)
            views = [view for view in self.attempt_markers(product) if view.run_id == run_id]
            decided: list[tuple[MarkerView, str, int]] = []
            for view in sorted(views, key=lambda item: item.heartbeat, reverse=True):
                if view.op is None or view.seen is None:
                    return None
                found = ledger.find(view.op, view.seen + 1, view.seen + LEDGER_WINDOW)
                if found is None:
                    return None
                window = ledger.read_range(view.seen + 1, found.n)
                winner = winners(window).get((run_id, view.attempt))
                if winner is None or winner.n != found.n or winner.state is None:
                    return None
                decided.append((view, winner.state.value, winner.n))
            if decided:
                view, state, entry = decided[0]
                return MarkedAttempt(
                    state=state,
                    entry=entry,
                    stale_after=view.heartbeat + ATTEMPT_STALE_S,
                    stale_after_s=int(ATTEMPT_STALE_S),
                )
        except Exception as exc:  # the caller refuses with its own text when nothing is found
            self.log.warning("Markers of run %s of %s not read: %s", run_id, product, exc)
        return None

    def _layout(self, product: str) -> LayoutMode:
        """The layout of the product's control plane; read once it names one.

        A store an open read scope found fresh stays fresh for that scope, so its questions
        answer at one state.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not know, or
                does not parse.
        """
        found = self._layouts.get(product)
        if found is not None:
            return found
        cache = self._run_entries_cache
        if cache is not None and product in cache.fresh:
            return LayoutMode.FRESH
        fs, control = self._control_fs(product)
        found = read_layout(fs, control)
        if found is LayoutMode.UNKNOWN:
            found = self._read_known_layout(product)[1]  # raises unless a writer fixed it meanwhile
        if found is not LayoutMode.FRESH:
            self._layouts[product] = found
        elif cache is not None:
            cache.fresh.add(product)
        return found

    def open_for_writing(self, product: str) -> LayoutMode:
        """Read `schema.json` before a write; upgrade a store written before the ledger.

        Once it names the ledger, the answer is kept for this repository. Returns LEDGER;
        FRESH for a store with no `schema.json` and no run, whose first run writer creates
        it; LEGACY on a driver without conditional writes, which keeps the old layout.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not write.
            ProductLabelMismatchError: The store records another label; nothing is written.
            ControlPlaneCorruptionError: The upgrade cannot read every run.
        """
        if self._layouts.get(product) is LayoutMode.LEDGER:
            return LayoutMode.LEDGER
        fs, control = self._control_fs(product)
        first, mode = self._read_known_layout(product)
        if mode is LayoutMode.LEDGER:
            self._layouts[product] = mode
            return mode
        if mode is LayoutMode.FRESH and not lists_a_run(fs, control):
            return mode
        if ConditionalWrite not in fs.capabilities():
            self._layouts[product] = LayoutMode.LEGACY
            return LayoutMode.LEGACY
        assert self._wal_reader is not None
        LegacyUpgrade(
            fs=fs,
            control=control,
            product=product,
            reader=self._wal_reader,
            first=first,
            check_label=lambda labels: stamp_product_label(fs, control, product, run_labels=labels),
            read_entry_events=lambda entry: self._read_entry_events(product, entry),
            run_uri=lambda run_id: self._resolver_uri(product, run_id),
            run_stale_threshold_s=self.run_stale_threshold_s,
        ).run()
        self._layouts[product] = LayoutMode.LEDGER
        if self._run_entries_cache is not None:
            self._run_entries_cache.entries_by_product.pop(product, None)
        return LayoutMode.LEDGER

    def refuse_unknown_layout(self, product: str) -> None:
        """Read `schema.json` and refuse a layout this release does not write; write nothing.

        A dry run's write, such as its claim, calls this instead of `open_for_writing`.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not write.
        """
        if self._layouts.get(product) is not LayoutMode.LEDGER:
            self._read_known_layout(product)

    def _read_known_layout(self, product: str) -> tuple[bytes | None, LayoutMode]:
        """Return the bytes of `schema.json`, None when absent, and the layout they name.

        Raises:
            LayoutUnknownError: They name a layout this version does not write.
        """
        fs, control = self._control_fs(product)
        try:
            first: bytes | None = bytes(fs.read_bytes(control.join(SCHEMA_FILENAME)))
        except FileNotFoundError:
            first = None
        mode = LayoutMode.FRESH if first is None else layout_of(first)
        if mode is LayoutMode.UNKNOWN:
            assert first is not None
            raise LayoutUnknownError(
                Message(
                    "The control plane of {product} names {layout} in .firecube/schema.json, "
                    "a layout this release does not read or write, so it returns no records "
                    "and writes nothing. Use the release that wrote the store.",
                    product=product,
                    layout=describe_layout(first),
                )
            )
        return first, mode

    def _resolver_uri(self, product: str, run_id: str) -> str:
        """The canonical URI of the directory of run `run_id`."""
        assert self._resolver is not None
        _control_path, control_uri = self._resolver(product)
        return control_uri.join(RUNS_DIRNAME, run_id).to_str()

    def _control_fs(self, product: str) -> tuple[StorageFilesystemFull, StorageUri]:
        """The bound driver and the product's `.firecube/` as that driver addresses it."""
        self._ensure_bound()
        assert self._resolver is not None
        control_path, _control_uri = self._resolver(product)
        return cast(StorageFilesystemFull, self._fs), control_path

    def ledger(self, product: str) -> Ledger:
        """The ledger of the product, read through the bound driver; its writers checkpoint."""
        fs, control = self._control_fs(product)
        return Ledger(fs, control, after_numbered=self.checkpoint_hook(product))

    def checkpoint_hook(self, product: str) -> Callable[[int, int, int | None], None]:
        """Return the hook a writer calls after its own entry: it writes a checkpoint when due.

        The writer of every `CHECKPOINT_INTERVAL`-th number writes one at its number. A writer
        that saw more than `LONG_TAIL` entries after the hint reads the hint again. It writes
        one at its number when the tail is still that long. The hint the writer starts from is
        the one `Ledger.head` found anchored in the ledger.
        """

        def after_numbered(n: int, seen: int, hint_n: int | None) -> None:
            due = n % CHECKPOINT_INTERVAL == 0
            if not due and (hint_n is None or seen - hint_n <= LONG_TAIL):
                return
            ledger = self.ledger(product)
            ledger.head()
            current = ledger.hint
            if not due and seen - (current.n if current is not None else 0) <= LONG_TAIL:
                return
            self._checkpoint_writer(product).write(n, hint=current, verify=False)

        return after_numbered

    def _checkpoint_store(self, product: str) -> CheckpointStore:
        fs, control = self._control_fs(product)
        return CheckpointStore(fs, control)

    def _checkpoint_writer(self, product: str) -> CheckpointWriter:
        ledger = self.ledger(product)
        return CheckpointWriter(
            self._checkpoint_store(product),
            read_entry=ledger.read,
            read_events=lambda entry: self._read_entry_events(product, entry),
            read_run=lambda run_id: self._summarized_run_entry(product, run_id),
        )

    def _summarized_run_entry(self, product: str, run_id: str) -> dict[str, Any] | None:
        """Read the run entry a checkpoint summarizes; None when it cannot be read.

        The summary is optional: without it a reader reads the run's `run.json`, so a read
        that fails only logs a warning.
        """
        self._ensure_bound()
        assert self._wal_reader is not None and self._resolver is not None
        try:
            run_dir, run_uri = run_dir_for(self._resolver, product, run_id)
            return self._wal_reader.read_run_entry(
                product=product, run_dir=run_dir, run_uri=run_uri, run_id=run_id
            )
        except Exception as exc:  # any failure leaves the summary out, which is never wrong
            self.log.warning(
                "Run %s of %s not summarized in the checkpoint: %s", run_id, product, exc
            )
            return None

    def _read_entry_events(self, product: str, entry: LedgerEntry) -> list[dict[str, Any]]:
        """The events ledger entry `entry` puts in effect: those of its frozen segments."""
        return self._read_run_events(product, self._entry_run_entry(product, entry))

    def _entry_run_entry(self, product: str, entry: LedgerEntry) -> dict[str, Any]:
        """The run entry of a ledger entry that took effect: its frozen segments and their digests."""
        self._ensure_bound()
        assert self._resolver is not None
        control_path, _control_uri = self._resolver(product)
        return {
            "product": product,
            "run_id": entry.run_id,
            "attempt": entry.attempt,
            "status": RunState.COMPLETE.value,
            "run_dir": control_path.join(RUNS_DIRNAME, entry.run_id).to_str(),
            "segments": list(entry.segments),
            "segment_digests": dict(entry.segment_digests),
            "ledger_number": entry.n,
        }

    def ledger_view(self, product: str) -> _LedgerView:
        """Return the ledger of the product and its head, from one head search.

        Inside `run_entries_cache_scope` the first call's view serves every later one, so
        the questions of the scope answer at one head.
        """
        cache = self._run_entries_cache
        if cache is not None and product in cache.ledger_views:
            return cache.ledger_views[product]
        ledger = self.ledger(product)
        view = _LedgerView(ledger=ledger, head=ledger.head())
        if cache is not None:
            cache.ledger_views[product] = view
        return view

    def _view_base(self, product: str, view: _LedgerView) -> Manifest | None:
        """The checkpoint a reader of `view` starts from; read once per view."""
        if not view.base_read:
            view.base = self._checkpoint_store(product).base(view.head, view.ledger.hint)
            view.base_read = True
            self._warn_if_stale(product, view)
        return view.base

    def _warn_if_stale(self, product: str, view: _LedgerView) -> None:
        """Warn about a hint older than a day; the warning names the rebuild command."""
        hours = stale_hours(view.ledger.hint)
        if view.base is None or hours is None:
            return
        self.log.warning(
            Message(
                "Checkpoint {n} of {product} is {hours:.1f} hours old and {tail} ledger "
                "entries behind the head. Consider writing a new one: {rebuild}",
                n=view.base.n,
                product=product,
                hours=hours,
                tail=view.head - view.base.n,
                rebuild=Operation("write_checkpoint"),
            )
        )

    def checkpoint_state(self, product: str, scope: Scope) -> LoadedState | None:
        """Load what `scope` needs from the product's checkpoint; None to replay every entry.

        A hint older than a day logs a warning that names the rebuild command.
        """
        view = self.ledger_view(product)
        if view.head == 0:
            return None
        base = self._view_base(product, view)
        if base is None:
            return None
        return load_state(
            self._checkpoint_store(product),
            head=view.head,
            hint=view.ledger.hint,
            read_entry=view.ledger.read,
            scope=scope,
            base=base,
        )

    def checkpoint_summary(
        self, product: str, scope: Scope, *, failed: bool = False
    ) -> Summary | None:
        """Read the manifest and the tail for `scope`, no block; None when the checkpoint cannot tell.

        Only a store of the ledger layout has one. A manifest whose counts and cover mean
        something else (written before `SUMMARY_VERSION`) tells nothing. Pass `failed` to make
        the failed flag exact: a tail `failed` or `abandon` entry that names no group then
        reads its run's `~runs` bucket.
        """
        if self._layout(product) is not LayoutMode.LEDGER:
            return None
        view = self.ledger_view(product)
        if view.head == 0:
            return None
        base = self._view_base(product, view)
        if base is None or not base.summary_current:
            return None
        return load_summary(
            head=view.head,
            base=base,
            read_entry=view.ledger.read,
            scope=scope,
            store=self._checkpoint_store(product) if failed else None,
        )

    def has_numbered_or_marked_runs(self, product: str) -> bool:
        """Tell whether the ledger holds an entry or `attempts/` lists a marker."""
        fs, control = self._control_fs(product)
        return Ledger(fs, control).holds_an_entry() or bool(view_markers(fs, control))

    def unfinished_runs_strict(self, *, product: str, upgrade: bool = False) -> list[RunInfo]:
        """Return the started and damaged runs; a run storage cannot read raises.

        Raises:
            ControlPlaneCorruptionError: One or more runs could not be read, so the answer
                cannot say that nothing is unfinished.
        """
        runs, unreadable = self.unfinished_runs(product=product, upgrade=upgrade)
        if unreadable:
            listed = ", ".join(f"{run_id} ({error})" for run_id, error in unreadable)
            raise ControlPlaneCorruptionError(f"runs of product {product} cannot be read: {listed}")
        return runs

    def abandon_run(
        self,
        *,
        product: str,
        run_id: str,
        reason: str,
        meta: dict[str, Any] | None = None,
        refuse_damaged: bool = True,
    ) -> dict[str, Any]:
        """Abandon a started run; refuse a damaged one unless `refuse_damaged` is False.

        A refused damaged run keeps its bytes and returns status `damaged`, `abandoned` False.
        """
        self.open_for_writing(product)
        return self._wal_writer.abandon_run(
            product=product, run_id=run_id, reason=reason, meta=meta, refuse_damaged=refuse_damaged
        )

    def abandon_unwritable_run(
        self, *, product: str, run_id: str, reason: str, meta: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        """Abandon a damaged run whose entry cannot hold a `run.json`; return None for any other run.

        Such an entry is a file under `runs/`, or a run directory whose `run.json` is a
        directory. It removes that file or directory, then records the run abandoned.

        Returns:
            The outcome `abandon_run` returns, or None when the run's entry can hold a record.

        Raises:
            ManifestError: The run is not recorded for the product.
            ControlPlaneCorruptionError: Storage cannot read the run.
        """
        entry = self._get_run_entry(product=product, run_id=run_id)
        record = classify_entry(entry)
        if not record.is_damaged:
            return None
        self.open_for_writing(product)
        assert self._resolver is not None
        fs = cast(StorageFilesystemFull, self._fs)
        run_dir, _run_uri = run_dir_for(self._resolver, product, run_id)
        meta_uri = run_dir.join("run.json")
        # The protocol's `rm` expands glob characters, which a run id may hold.
        delete = _literal_delete(fs, operation="abandon")
        if record.reason == RUN_ENTRY_NOT_A_DIRECTORY:
            delete(run_dir)
        elif fs.isdir(meta_uri):
            _remove_tree_literally(fs, meta_uri, delete)
        else:
            return None
        if self._layout(product) is LayoutMode.LEDGER:
            return self._wal_writer._abandon_damaged(product, run_id, reason, entry, None)
        self._wal_writer.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=self.get_product_root_uri(product),
            output_format="control",
            size=0,
            meta={"operation": "abandon_run", "reason": reason, **(meta or {})},
            status=RunState.ABANDONED.value,
            error=reason,
            refuse_ended=False,
        )
        return {
            "product": product,
            "run_id": run_id,
            "status": RunState.ABANDONED.value,
            "abandoned": True,
        }

    def list_chunks(
        self,
        pattern: str | None = None,
        product: str | None = None,
        before: datetime | None = None,
        after: datetime | None = None,
        chunk_type: str | None = None,
        status: str | None = None,
        include_replaced: bool = False,
        meta: dict[str, Any] | None = None,
        time_min_after: str | None = None,
        time_max_before: str | None = None,
        time_overlaps: tuple[str, str] | None = None,
        filter_fn: Callable[[SpanInfo], bool] | None = None,
        refuse_unparseable: bool = False,
        touching: tuple[str, int, int] | None = None,
    ) -> list[SpanInfo]:
        """List records; `touching`, `(group, start, end)`, lets a ledger store skip other entries."""
        return self._projection.list_chunks(
            touching=touching,
            pattern=pattern,
            product=product,
            before=before,
            after=after,
            chunk_type=chunk_type,
            status=status,
            include_replaced=include_replaced,
            meta=meta,
            time_min_after=time_min_after,
            time_max_before=time_max_before,
            time_overlaps=time_overlaps,
            filter_fn=filter_fn,
            refuse_unparseable=refuse_unparseable,
        )

    def mark_chunks_replaced(
        self,
        chunk_keys: list[str],
        product: str,
        replacement_timestamp: float,
        *,
        meta_updates_by_key: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        return self._wal_writer.mark_chunks_replaced(
            chunk_keys,
            product,
            replacement_timestamp,
            meta_updates_by_key=meta_updates_by_key,
        )

    def remove_from_manifest(
        self, manifest_uri: str, chunks_to_remove: list[SpanInfo], *, base: int | None = None
    ) -> tuple[int, int]:
        """Record the chunks replaced; with `base`, their records are the view read at that head."""
        return self._wal_writer.remove_from_manifest(chunks_to_remove, base=base)

    def pinned_heads(self, products: Iterable[str]) -> dict[str, int]:
        """Return the ledger head the open read scope pinned for each of `products` it read."""
        cache = self._run_entries_cache
        if cache is None:
            return {}
        return {
            product: cache.ledger_views[product].head
            for product in products
            if product in cache.ledger_views and self._layout(product) is LayoutMode.LEDGER
        }

    def acquire_claim(
        self, *, product: str, domain: WriteDomain, owner_id: str, upgrade: bool = True
    ):
        """Acquire a claim; a marker-covered claim of an ended attempt is let go.

        A region, Parquet path, append or schema-setup claim is covered by its attempt's
        marker, even on a group the store does not hold yet. When `owner_id` names a ledger
        attempt this process writes, its marker is read after the claim exists, so a sweep
        that tombstoned the marker before listing claims is never outrun. A claim of a dry
        run passes `upgrade=False`: a store written before the ledger is left as it is, and
        an unknown layout is still refused.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not write.
            RunAlreadyTerminalError: The attempt's marker is a tombstone or gone; the claim
                is released.
        """
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        if upgrade:
            self.open_for_writing(product)
        else:
            self.refuse_unknown_layout(product)
        handle = self.claims.acquire(product=product, domain=domain, owner_id=owner_id)
        if domain.category not in _MARKER_COVERED_CATEGORIES:
            return handle
        for (writer_product, run_id), writer in list(self._writers.items()):
            covered = owner_id == run_id or owner_id.startswith(f"{run_id}:")
            if writer_product != product or not covered or not isinstance(writer, LedgerRunWriter):
                continue
            try:
                writer.refuse_ended_marker()
            except BaseException:
                with suppress(Exception):
                    handle.release()
                raise
        return handle

    def list_claims(self, *, product: str | None = None) -> list[ClaimInfo]:
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.list_claims(product=product)

    def list_stale_claims(self, *, product: str) -> list[ClaimInfo]:
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.list_stale_claims(product=product)

    def clear_claim(self, *, product: str, domain_id: str, force: bool = False) -> bool:
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.clear_claim(product=product, domain_id=domain_id, force=force)

    def list_product_claims(self, *, product: str) -> list[ClaimInfo]:
        """List one product's claims from a fresh listing; raise when the listing fails.

        See `FilesystemClaimService.list_product_claims`.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not know, or
                does not parse. No claim is listed.
        """
        self._layout(product)
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.list_product_claims(product=product)

    def read_claim_by_domain(self, *, product: str, domain: str) -> ClaimInfo | None:
        """Read one claim by its domain id with one GET, or return None when it is absent.

        Raises ControlPlaneCorruptionError on a claim file that cannot be read or parsed.
        """
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.read_claim_by_domain(product=product, domain=domain)

    def resolve_claim_owner(self, *, product: str, owner_id: str) -> ClaimOwner:
        """Return the recorded runs among the candidate run ids of a claim owner id.

        The candidates are the owner id and each of its prefixes ending just before a `:`.
        Reads one run entry per candidate, never a product-wide run listing. A candidate that
        is not a valid run id is not a run. Read errors propagate.
        """
        self._ensure_bound()
        assert self._resolver is not None
        assert self._wal_reader is not None
        runs: list[RunInfo] = []
        for candidate in _owner_candidates(owner_id):
            try:
                run_dir, run_uri = run_dir_for(self._resolver, product, candidate)
            except ValueError:
                continue
            entry = self._wal_reader.read_run_entry(
                product=product, run_dir=run_dir, run_uri=run_uri, run_id=candidate
            )
            if entry is not None:
                runs.append(self._run_info_from_entry(product, {**entry, "run_id": candidate}))
        return ClaimOwner(owner_id=owner_id, runs=tuple(runs))

    def write_checkpoint(self, product: str) -> dict[str, Any]:
        """Write the checkpoint at the ledger head, reading and repairing every block it names.

        It reads the `run.json` of every run that has a winning entry and no run summary, at
        an unmoved head too. A summary it stores replaces the manifest at the head.
        Refuses while claims or unfinished runs exist, as the checkpoint did. Returns the
        checkpoint number, the head, the manifest and the repaired blocks. A store written
        before the ledger has nothing to checkpoint: it returns checkpoint 0 and writes nothing.

        Raises:
            ManifestError: Claims or unfinished runs exist; nothing is written.
            CheckpointDamageError: A block of the fold from entry 1, which replaces a block
                that does not rebuild to its digest, is damaged as soon as it is stored.
        """
        started = time.time()
        self._ensure_product_control_root(product)
        self.open_for_writing(product)
        self._assert_compaction_allowed(product)
        if self._layout(product) is not LayoutMode.LEDGER:
            # A store written before the ledger has no entry to checkpoint; its readers replay.
            return {
                "product": product,
                "checkpoint": 0,
                "head": 0,
                "written": False,
                "manifest": None,
                "repaired": [],
            }
        ledger = self.ledger(product)
        head = ledger.head()
        result = self._checkpoint_writer(product).write(head, hint=ledger.hint, verify=True)
        record_wal_snapshot_rebuild(time.time() - started)
        _control_path, control_uri = self._resolver(product)  # type: ignore[misc]
        return {
            "product": product,
            "checkpoint": result.n,
            "head": head,
            "written": result.written,
            "manifest": control_uri.join(*manifest_key(result.n).split("/")).to_str()
            if result.n
            else None,
            "repaired": list(result.repaired),
        }

    def ledger_head(self, product: str) -> int:
        """Return the head of the product's ledger from listings only; 0 before the ledger layout.

        The checkpoint hint is not read, so a damaged hint does not fail the question.
        """
        if self._layout(product) is not LayoutMode.LEDGER:
            return 0
        return self.ledger(product).head_by_listing()

    def checkpoint_status(self, product: str) -> dict[str, Any]:
        """Report the checkpoint the hint names: its number, the head, the tail and its age.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not know, or
                does not parse.
            ManifestError: The hint does not parse, or the manifest it names is missing or
                does not match it.
        """
        self._layout(product)
        fs, control = self._control_fs(product)
        hint_at = hint_uri(control)
        try:
            raw = fs.read_bytes(hint_at)
        except FileNotFoundError:
            return {"exists": False}
        hint = read_hint(fs, control)
        if hint is None:
            raise ManifestError(
                f"The checkpoint hint {hint_at.to_str()} is damaged: {bytes(raw)[:80]!r}. "
                "Rebuild the checkpoint."
            )
        store = self._checkpoint_store(product)
        manifest_at = store.uri(hint.manifest)
        try:
            manifest = store.read_manifest(hint.n, digest=hint.sha256)
        except CheckpointDamageError as exc:
            raise ManifestError(
                f"The checkpoint manifest {manifest_at.to_str()} that the hint names is missing "
                f"or unreadable: {exc}. Rebuild the checkpoint."
            ) from exc
        head = self.ledger(product).head()
        age = time.time() - hint.written_at if hint.written_at is not None else 0.0
        return {
            "exists": True,
            "checkpoint": hint.n,
            "head": head,
            "tail": head - hint.n,
            "manifest": manifest_at.to_str(),
            "blocks": len(manifest.refs),
            "active_spans": manifest.active_spans,
            "written_at": (
                datetime.fromtimestamp(hint.written_at, tz=UTC).isoformat()
                if hint.written_at is not None
                else None
            ),
            "age_seconds": age,
        }

    def get_product_root_uri(self, product: str) -> str:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        _path, uri = self._resolver.product_root(product)
        return uri.to_str()

    def get_control_root_uri(self, product: str) -> str:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        _path, uri = self._resolver(product)
        return uri.to_str()

    def _matches_pattern(self, key: str, pattern: str) -> bool:
        regex_pattern = f"^{pattern.replace('*', '.*').replace('?', '.')}$"
        try:
            return bool(re.match(regex_pattern, key))
        except re.error:
            return False

    def _get_fs(self, uri: str | StorageUri) -> tuple[StorageFilesystem, StorageUri]:
        if not uri:
            raise ManifestError("Invalid manifest URI")
        root_uri = uri if isinstance(uri, StorageUri) else StorageUri.parse(str(uri))
        if self._filesystem is not None:
            return self._filesystem, root_uri
        return _open_controlplane_fs_cached(
            root_uri,
            binding=self.binding,
            cache=self._fs_cache,
        )

    @staticmethod
    def _entry_to_uri(entry: Any, base_uri: StorageUri) -> StorageUri:
        name = entry.get("name") if isinstance(entry, dict) else entry
        if isinstance(name, StorageUri):
            return name
        raw = str(name or "")
        if "://" in raw:
            return StorageUri.parse(raw)
        if base_uri.protocol == "file" and raw.startswith("/"):
            return StorageUri.from_local_path(raw)
        path = raw
        if base_uri.authority and path.startswith(f"{base_uri.authority}/"):
            path = path[len(base_uri.authority) + 1 :]
        return StorageUri(protocol=base_uri.protocol, authority=base_uri.authority, path=path)

    def _manifest_uri_for_product(self, product: str) -> str:
        return self.get_control_root_uri(product)

    def _product_from_manifest_uri(self, manifest_uri: str) -> str:
        parts = StorageUri.parse(str(manifest_uri)).path.rstrip("/").split("/")
        if parts and parts[-1] == CONTROL_DIRNAME:
            return parts[-2]
        return parts[-1]

    def _ensure_bound(self) -> None:
        if self._resolver is not None and self._fs is not None:
            return
        base_uri = self._base_uri
        if not base_uri.to_str():
            raise ManifestError("ChunkManager requires an output base URI.")
        fs, base_path = self._get_fs(base_uri)
        self._resolver = _ControlRootResolver(self, base_path, fs)
        self._fs = fs
        self.claims = FilesystemClaimService(
            fs=cast(StorageFilesystemFull, fs), control_root_resolver=self._resolver
        )
        self._wal_reader = WalReader(
            fs=fs,
            resolver=self._resolver,
            log=self.log,
            run_stale_threshold_s=self.run_stale_threshold_s,
        )

    def _writer(
        self,
        product: str,
        run_id: str,
        *,
        resume_existing: bool = False,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> RunEventWriter:
        return self._wal_writer._writer(
            product,
            run_id,
            resume_existing=resume_existing,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def _build_run_record(
        self,
        *,
        run_id: str,
        output_path: str,
        output_format: str,
        status: str,
        size: int,
        meta: dict[str, Any],
        error: str | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> dict[str, Any]:
        return ManifestWalWriter._build_run_record(
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            status=status,
            size=size,
            meta=meta,
            error=error,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def _ensure_product_control_root(self, product: str) -> None:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        control_path, _control_uri = self._resolver(product)
        if self._fs.exists(control_path):
            return
        try:
            self._fs.makedirs(control_path, exist_ok=True)
        except Exception:
            self.log.debug("makedirs failed for %s (non-fatal)", control_path)
        try:
            self._fs.makedirs(control_path.join(RUNS_DIRNAME), exist_ok=True)
            self._fs.makedirs(control_path.join(CLAIMS_DIRNAME), exist_ok=True)
        except Exception:
            self.log.debug("makedirs failed for %s (non-fatal)", control_path)

    def _product_control_exists(self, product: str) -> bool:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        control_path, _control_uri = self._resolver(product)
        return bool(self._fs.exists(control_path))

    def _load_current_state(self, product: str) -> dict[str, dict[str, Any]]:
        return self._projection._load_current_state(product)

    def _list_run_entries(self, product: str) -> list[dict[str, Any]]:
        self._ensure_bound()
        assert self._wal_reader is not None
        if self._run_entries_cache is not None:
            cached = self._run_entries_cache.entries_by_product.get(product)
            if cached is not None:
                return cached
            result = self._wal_reader.list_run_entries(product)
            self._run_entries_cache.entries_by_product[product] = result
            return result
        return self._wal_reader.list_run_entries(product)

    def _projected_run_entries(self, product: str) -> list[dict[str, Any]]:
        """List the run entries a projection of the spans reads; a damaged one is left out.

        Every reader of the spans lists runs here.

        Raises:
            ControlPlaneCorruptionError: A damaged run has event segments, so its spans may
                count and cannot be judged. The message names the run and its abandon.
        """
        entries = self._list_run_entries(product)
        projected: list[dict[str, Any]] = []
        for entry in entries:
            record = classify_entry(entry)
            if not record.is_damaged:
                projected.append(entry)
            elif record.parts > 0:
                raise self._damaged_run_refusal(
                    product, str(entry.get("run_id", "")), damage=describe_damage(record.reason)
                )
        return projected

    def _effective_run_entries(
        self,
        product: str,
        touching: tuple[str, int, int] | None = None,
        *,
        skipped: list[LedgerEntry] | None = None,
    ) -> list[dict[str, Any]]:
        """The runs whose ledger entry took effect, in number order, as run entries.

        Each names only the segments its entry freezes. With `touching`, `(group, start,
        end)`, an entry whose footprint misses those half-open slots is left out unread,
        and goes into `skipped` when it is given. An entry of a run folded before it is
        kept: it may move that run's records. The entries are those of the head an open
        read scope pinned, so a replay answers at the head its scope's questions use.
        """
        self._ensure_bound()
        entries = self._entries_through_head(product)
        winning = winners(entries)
        effective: list[dict[str, Any]] = []
        # An entry of a run already folded may move that run's records out of the slots.
        folded_runs: set[str] = set()
        for entry in entries:
            won = winning.get(entry.key)
            if not entry.puts_spans_in_effect or won is None or won.n != entry.n:
                continue
            if (
                touching is not None
                and entry.run_id not in folded_runs
                and not entry.touches(*touching)
            ):
                if skipped is not None:
                    skipped.append(entry)
                continue
            folded_runs.add(entry.run_id)
            effective.append(self._entry_run_entry(product, entry))
        return effective

    def own_run_spans(self, *, product: str, run_id: str) -> list[SpanInfo]:
        """The active spans a run that has not ended recorded so far, by its own segments.

        The run's cached writer flushes first. In the ledger layout only the segments of the
        writer's own attempt count.
        """
        self._ensure_bound()
        assert self._resolver is not None
        writer = self._writers.get((product, run_id))
        if writer is not None:
            writer.flush()
        _control_path, control_uri = self._resolver(product)
        entry = self._get_run_entry(product=product, run_id=run_id)
        if isinstance(writer, LedgerRunWriter):
            entry = {**entry, "segments": writer.own_segments}
        current: dict[str, dict[str, Any]] = {}
        apply_events(current, self._read_run_events(product, entry), self.log)
        return [
            record_to_chunk_info(product, record, control_uri)
            for record in current.values()
            if record.get("type") == "span" and record.get("status") == "active"
        ]

    def _ledger_winners(self, product: str) -> dict[tuple[str, str | None], Any]:
        """The winning terminal entry of each attempt, from every entry up to the head.

        Inside a read scope the head is the one the scope pinned.
        """
        return winners(self._entries_through_head(product))

    def _entries_through_head(self, product: str) -> list[LedgerEntry]:
        """Read every entry from 1 to the head of the product's ledger view, up to a gap."""
        view = self.ledger_view(product)
        return view.ledger.read_through(view.head)

    def _read_run_events(self, product: str, run_entry: dict[str, Any]) -> list[dict[str, Any]]:
        """Return the events of one run.

        A run entry built from `run.json` takes the digests of the ledger entry that its
        record names (`_recorded_digests`); one built from a ledger entry carries them.

        Raises:
            ControlPlaneCorruptionError: A segment cannot be listed or read, does not parse,
                or differs from its digest; for the last two, the message names the run and
                its abandon. The ledger entry that the record names does not parse.
        """
        self._ensure_bound()
        assert self._wal_reader is not None
        if "segment_digests" not in run_entry:
            run_entry = {**run_entry, "segment_digests": self._recorded_digests(product, run_entry)}
        events, damage = self._wal_reader.replay_run(product, run_entry)
        if damage is not None:
            raise self._damaged_run_refusal(
                product, str(run_entry.get("run_id", "")), damage=damage
            )
        return events

    def _recorded_digests(
        self, product: str, run_entry: Mapping[str, Any]
    ) -> dict[str, SegmentDigest]:
        """Return the segment digests of the ledger entry that a run record names.

        Only a record of the ledger layout names an attempt and a ledger number. That entry
        is read by key: one GET, none when the open read scope's ledger holds it. An entry
        that is absent, or of another run or attempt, gives no digest, so the segments of an
        unfinished attempt, of another attempt and of the old layout are read unchecked.

        Raises:
            ControlPlaneCorruptionError: The named ledger entry does not parse.
        """
        n, attempt = run_entry.get("ledger_number"), run_entry.get("attempt")
        if not isinstance(n, int) or isinstance(n, bool) or n < 1 or not isinstance(attempt, str):
            return {}
        cache = self._run_entries_cache
        view = cache.ledger_views.get(product) if cache is not None else None
        ledger = view.ledger if view is not None else self.ledger(product)
        entry = ledger.read(n)
        if (
            entry is None
            or not entry.is_terminal
            or entry.run_id != run_entry.get("run_id")
            or entry.attempt != attempt
        ):
            return {}
        return dict(entry.segment_digests)

    def _damaged_run_refusal(
        self, product: str, run_id: str, *, damage: str
    ) -> ControlPlaneCorruptionError:
        """Build the refusal of a reader that meets a damaged run with event segments."""
        return ControlPlaneCorruptionError(
            Message(
                "Run {run_id} of {product} is damaged ({damage}), and its spans cannot be "
                "judged, so nothing is read.{abandon}",
                run_id=run_id,
                product=product,
                damage=damage,
                abandon=abandon_hint(self.get_product_root_uri(product), run_id, confirm=True),
            )
        )

    def _parse_iso_dt(self, value: Any) -> datetime | None:
        if not isinstance(value, str):
            return None
        raw = value.strip()
        if not raw:
            return None
        try:
            if raw.endswith("Z"):
                raw = raw[:-1] + "+00:00"
            parsed = datetime.fromisoformat(raw)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return parsed
        return parsed.astimezone(UTC).replace(tzinfo=None)

    def _unparseable_bounds(
        self, meta: dict[str, Any] | None, fields: tuple[str, ...]
    ) -> tuple[str, str] | None:
        """Return the recorded `(time_min, time_max)` when any of ``fields`` is set but unparseable.

        Absent (``None``) or blank bounds are not unparseable: such spans stay outside
        time-range filters, as before.
        """
        if not isinstance(meta, dict):
            return None
        for field_name in fields:
            raw = meta.get(field_name)
            if raw is None or (isinstance(raw, str) and not raw.strip()):
                continue
            if self._parse_iso_dt(raw) is None:
                return str(meta.get("time_min")), str(meta.get("time_max"))
        return None

    def _refuse_unparseable_spans(self, spans: list[tuple[str, str, str]]) -> None:
        if spans:
            raise UnparseableSpanBoundsError(spans)

    def _meta_time_overlaps(
        self,
        meta: dict[str, Any] | None,
        start: str,
        end: str,
    ) -> bool:
        if not isinstance(meta, dict):
            return False
        chunk_start = self._parse_iso_dt(meta.get("time_min"))
        chunk_end = self._parse_iso_dt(meta.get("time_max"))
        window_start = self._parse_iso_dt(start)
        window_end = self._parse_iso_dt(end)
        if chunk_start is None or chunk_end is None or window_start is None or window_end is None:
            return False
        return chunk_start <= window_end and chunk_end >= window_start

    def _load_history_records(self, product: str) -> list[dict[str, Any]]:
        return self._projection._load_history_records(product)

    def _run_info_from_entry(
        self,
        product: str,
        payload: dict[str, Any],
        *,
        winning: dict[tuple[str, str | None], Any] | None = None,
    ) -> RunInfo:
        return self._projection._run_info_from_entry(product, payload, winning=winning)

    def run_started_at(self, *, product: str, run_id: str) -> float | None:
        """Return when run `run_id` started, as `list_runs` reports it; None when not recorded.

        Inside a read scope the first answer serves the scope, as its run listing does.

        Raises:
            ControlPlaneCorruptionError: Storage cannot read the run.
        """
        cache = self._run_entries_cache
        if cache is not None and (product, run_id) in cache.started_at:
            return cache.started_at[(product, run_id)]
        try:
            entry = self._get_run_entry(product=product, run_id=run_id)
        except ControlPlaneCorruptionError:
            raise
        except ManifestError:
            found = None
        else:
            found = self._run_info_from_entry(product, entry).started_at
        if cache is not None:
            cache.started_at[(product, run_id)] = found
        return found

    def _get_run_entry(self, *, product: str, run_id: str) -> dict[str, Any]:
        self._ensure_bound()
        assert self._wal_reader is not None and self._resolver is not None
        run_dir, run_uri = run_dir_for(self._resolver, product, run_id)
        try:
            entry = self._wal_reader.read_run_entry(
                product=product, run_dir=run_dir, run_uri=run_uri, run_id=run_id
            )
        except Exception as exc:
            record_wal_corruption()
            msg = f"Failed to read run metadata for {run_dir.to_str()}: {exc}"
            self.log.error(msg)
            raise ControlPlaneCorruptionError(msg) from exc
        if entry is None:
            raise ManifestError(f"Run '{run_id}' not found for product '{product}'.")
        return entry

    def _read_run(self, *, product: str, run_id: str) -> tuple[RunInfo, dict[str, Any]]:
        """Read one run by id, and its segments too when its state is terminal.

        In the ledger layout the state and number are those `ledger_run_state` and
        `deciding_entry` give, as in the run listing. A terminal run whose segments do not
        parse, or do not match the digests of the entry that numbers it, is damaged, with the
        reason `unreadable_run_segment`. Returns the run and its entry.

        Raises:
            ManifestError: The run is not recorded for the product.
            ControlPlaneCorruptionError: Storage cannot read the run.
        """
        entry = self._get_run_entry(product=product, run_id=run_id)
        winning = (
            self._ledger_winners(product) if self._layout(product) is LayoutMode.LEDGER else None
        )
        info = self._run_info_from_entry(product, entry, winning=winning)
        assert self._wal_reader is not None
        if info.is_terminal:
            deciding = next(
                (won for won in (winning or {}).values() if won.n == info.ledger_number), None
            )
            checked = {
                **entry,
                "segment_digests": dict(deciding.segment_digests) if deciding is not None else {},
            }
            if self._wal_reader.segment_damage(product, checked) is not None:
                info = replace(info, status=RunState.DAMAGED.value, error=UNREADABLE_RUN_SEGMENT)
        return info, entry

    def _assert_compaction_allowed(self, product: str) -> None:
        # A fresh, strict listing: a cached or failed listing must not read as "no claims".
        claims = self.list_product_claims(product=product)
        if claims:
            rendered = ", ".join(
                f"{claim.domain} (owner={claim.owner_id}, stale={claim.stale})" for claim in claims
            )
            raise ManifestError(
                f"Cannot rebuild checkpoint for {product}: blocking claims exist: {rendered}. "
                "Clear claims explicitly first."
            )

        # A rebuild starts no run, so it never marks a store; an unmarked store gets the full scan.
        # A tombstone whose run is recorded ended (an abandon) blocks nothing: the ledger holds
        # its terminal entry already.
        blocking_runs = [
            run for run in self.unfinished_runs_strict(product=product) if not run.is_terminal
        ]
        if blocking_runs:
            rendered = ", ".join(
                f"{run.run_id} (status={run.status}: {describe_damage(run.error)})"
                if run.is_damaged
                else f"{run.run_id} (status={run.status}, updated_at={run.updated_at:.0f}, "
                f"stale={run.stale})"
                for run in blocking_runs
            )
            refusal = Message(
                "Cannot rebuild checkpoint for {product}: non-terminal runs exist: {runs}. "
                "Abandon stale runs explicitly first; abandon a damaged run by its id.",
                product=product,
                runs=rendered,
            )
            product_uri = self.get_product_root_uri(product)
            hints = [
                abandon_hint(product_uri, run.run_id, confirm=abandon_needs_confirmation(run))
                for run in blocking_runs
                if run.is_damaged
            ]
            raise ManifestError(Message.join("", [refusal, *hints]))

    def close(self) -> None:
        """Flush all WAL writers and release bound filesystem resources."""
        for writer in list(self._writers.values()):
            try:
                writer.flush()
            except Exception:
                self.log.warning("Failed to flush WAL writer on close (events may be lost)")
            with suppress(Exception):
                writer.close()
        self._writers.clear()
        self._layouts.clear()
        self._fs_cache.clear()
        self._resolver = None
        self._fs = None
        self._wal_reader = None
        self.claims = None

    def _binding_key_for(
        self,
        binding: StorageBinding,
    ) -> str:
        """Stable cache key for filesystem binding."""
        ck = binding.cache_key()
        return f"{ck.driver}:{ck.protocol}:{ck.authority or ''}:{ck.endpoint_url or ''}:{ck.region or ''}:{ck.credential_fingerprint or ''}"

    def _storage_config_from_binding(self, binding: StorageBinding) -> Any:
        from firecube.core.storage.session import storage_config_from_binding

        return storage_config_from_binding(binding)
