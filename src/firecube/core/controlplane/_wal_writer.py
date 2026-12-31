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

"""WAL write collaborator for `ManifestRepository`."""

from __future__ import annotations

import contextlib
import json
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Final, cast

from firecube.core.controlplane import types
from firecube.core.controlplane._ledger import (
    LEGACY_ATTEMPT,
    AbandonOutcome,
    EntryPlan,
    LayoutMode,
    LedgerRunWriter,
    ReplanLimitError,
    RunRecordSnapshot,
    Settled,
    after_abandon,
    append_ended_attempt_event,
    attempt_record_change,
    footprint_of,
    list_markers,
    number_abandon,
    open_layout_for_writing,
    read_run_record,
    rewrite_attempt_record,
    tombstone,
    winners,
)
from firecube.core.controlplane._paths import _validate_run_id
from firecube.core.controlplane._run_state import (
    LedgerKind,
    RunState,
    classify_entry,
    describe_damage,
    is_terminal_status,
)
from firecube.core.controlplane.events import ConsolidatedTimeCoord, RunEventWriter
from firecube.core.controlplane.ranges import normalize_index_ranges, subtract_index_ranges
from firecube.core.controlplane.repo_utils import parse_pod_run_id_slot
from firecube.core.controlplane.types import (
    EVENT_INDEX_ENSURED,
    EVENT_SLOT_INDEX_MODEL_RECORDED,
    EVENT_SLOT_INDEX_MODEL_VERIFIED,
    MAINTENANCE_KIND,
    MAINTENANCE_OPS,
    SCHEMA_VERSION,
    STATE_DELETED_BY_FIRECUBE,
    IndexEnsuredEvent,
    RunAlreadyTerminalError,
    SpanCoverage,
    build_span_entry,
)
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError, Message
from firecube.core.storage.uri import StorageUri

# The run event that records each terminal state.
_TERMINAL_EVENTS: Final[Mapping[RunState, str]] = {
    RunState.COMPLETE: types.EVENT_RUN_COMPLETED,
    RunState.FAILED: types.EVENT_RUN_FAILED,
    RunState.ABANDONED: types.EVENT_RUN_ABANDONED,
}


type Generation = tuple[float, str | None, str | None]
"""A record's write timestamp, its status and its extent: the span payload, or `None`."""


class StalePlanError(ManifestError):
    """A record a deletion plan names was rewritten or removed after the plan was made.

    The deletion stops before it changes the records; make the plan again. A record's
    generation is its write timestamp, status and extent (`record_generation`), so a write
    of one key that repeats all three looks alike.
    """


class StalePlanAfterDeletionError(StalePlanError):
    """A planned record changed after the deletion had begun deleting payload of the plan.

    The records are left as they are, so active records may name deleted payload.

    Attributes:
        deleted: The keys whose payload the deletion attempted to delete before the refusal;
            each may already have been deleted.
    """

    def __init__(self, message: object, *, deleted: Sequence[str]) -> None:
        super().__init__(message)
        self.deleted = tuple(deleted)

    def __reduce__(self) -> tuple[Any, ...]:
        return (_stale_after_deletion, (self.args[0] if self.args else "", self.deleted))


def _stale_after_deletion(message: object, deleted: Sequence[str]) -> StalePlanAfterDeletionError:
    return StalePlanAfterDeletionError(message, deleted=deleted)


def stale_after_deletion(
    product: str, deleted: Sequence[str], cause: StalePlanError
) -> StalePlanAfterDeletionError:
    """Return the refusal of a record commit that comes after payload of the plan was deleted."""
    shown = ", ".join(sorted(deleted)[:10]) + (", ..." if len(deleted) > 10 else "")
    return StalePlanAfterDeletionError(
        Message(
            "{cause} The deletion had already attempted to delete the payload of {count} "
            "planned key(s) of {product}, which may already have been deleted ({keys}); their "
            "records were left as they are and may name deleted payload.",
            cause=str(cause),
            count=len(deleted),
            product=product,
            keys=shown,
        ),
        deleted=deleted,
    )


def record_generation(record: Any) -> Generation:
    """Return the generation of a projected record: write timestamp, status and extent.

    The extent is the record's span payload, which holds the arrays, slot ranges, state array
    and strategy a deletion acts on; a trim changes it and keeps the timestamp. A record
    without one, such as a chunk record, is placed by its key alone.
    """
    payload = record.record.get("span") if isinstance(record.record, dict) else None
    extent = None if payload is None else json.dumps(payload, sort_keys=True, default=str)
    return (float(record.timestamp), record.status, extent)


def refuse_changed_records(
    product: str, generations: Mapping[str, Generation | None], records: Iterable[Any]
) -> None:
    """Refuse when a planned key's active record in `records` is not the planned generation.

    `generations` maps each planned key to the generation of its planned active record, or
    to `None` for a planned record that was not active, whose key may then hold no active
    record. A planned active key without an active record is changed too.

    Raises:
        StalePlanError: A planned key's active record differs from its planned generation.
    """
    current = {record.key: record_generation(record) for record in records if record.is_active}
    changed = sorted(key for key, stamp in generations.items() if current.get(key) != stamp)
    if changed:
        shown = ", ".join(changed[:5]) + (", ..." if len(changed) > 5 else "")
        raise StalePlanError(
            Message(
                "The records of {product} changed since the plan was made: {count} planned "
                "record(s) were rewritten or removed ({keys}). The deletion stops before it "
                "changes them; make the plan again.",
                product=product,
                count=len(changed),
                keys=shown,
            )
        )


def _misses_planned_key(generations: Mapping[str, Generation | None], chunks: list[Any]) -> bool:
    """Tell whether a planned active key is not among `chunks`.

    `list_chunks` leaves run records out unless asked for them, and a plan may name one, so
    the caller then reads the run records too.
    """
    keys = {chunk.key for chunk in chunks if chunk.is_active}
    return any(key not in keys for key, planned in generations.items() if planned is not None)


class _RemovalPlanner:
    """The plan of one removal run: which active records it replaces or trims, on which view.

    `plan` reads the ledger head, then the active records, and decides each key; `write`
    appends the decided records to the run. `again` does both on a new view. A key an
    earlier plan trimmed that is no longer active gets a replaced copy, so the earlier trim,
    still in the run's segments, cannot make it active again.
    """

    def __init__(
        self,
        wal: ManifestWalWriter,
        *,
        product: str,
        removals: Mapping[str, Sequence[Sequence[int]] | None],
        replacement_timestamp: float,
        meta_updates_by_key: Mapping[str, Mapping[str, Any]],
        view: tuple[int, list[Any]] | None = None,
        generations: Mapping[str, Generation | None] | None = None,
    ) -> None:
        self._wal = wal
        # A head and the records read at it, for the first plan only.
        self._view = view
        # The planned generation of each key; a plan on a new view refuses a changed one.
        self._generations = generations
        self._product = product
        self._removals = dict(removals)
        self._timestamp = replacement_timestamp
        self._meta_updates = meta_updates_by_key
        self._records: list[tuple[str, dict[str, Any]]] = []
        self._trimmed: dict[str, dict[str, Any]] = {}
        self._counts = {"marked_count": 0, "trimmed_count": 0}

    @property
    def writes(self) -> bool:
        """True when the last plan appends a record."""
        return bool(self._records)

    def plan(self) -> EntryPlan:
        """Decide every key on a new view, read at the head the plan is based on.

        The first plan takes the view the planner was given, when it was given one. With
        planned generations, a plan on a new view refuses a key whose record changed.

        Raises:
            StalePlanError: A planned key's active record on the new view is not its planned
                generation.
        """
        repo = self._wal._repo
        ledger = repo._layout(self._product) is LayoutMode.LEDGER
        given, self._view = self._view, None
        if given is not None and ledger:
            base, chunks = given
        else:
            # One head search serves the base and the view: it holds every entry up to it.
            with repo.run_entries_cache_scope():
                base = repo.ledger_view(self._product).head if ledger else 0
                chunks = repo.list_chunks(product=self._product, include_replaced=False)
                if self._generations is not None and _misses_planned_key(self._generations, chunks):
                    chunks += repo.list_chunks(product=self._product, chunk_type="run")
            if self._generations is not None:
                refuse_changed_records(self._product, self._generations, chunks)
        active = {chunk.key: chunk for chunk in chunks if chunk.is_active}
        records: list[tuple[str, dict[str, Any]]] = []
        footprint: dict[str, list[list[int]]] = {}
        counts = {"marked_count": 0, "trimmed_count": 0}
        trimmed: dict[str, dict[str, Any]] = {}
        for key, removed in self._removals.items():
            chunk = active.get(key)
            if chunk is None:
                continue
            record = dict(chunk.record or {})
            group, extent = _span_extent(record)
            if extent:
                footprint.setdefault(group, []).extend(extent)
            left = (
                subtract_index_ranges(extent, normalize_index_ranges(list(removed)))
                if removed is not None and extent
                else []
            )
            if left:
                trimmed[key] = _trimmed_record(record, left)
                records.append((types.EVENT_RECORD_UPSERT, trimmed[key]))
                counts["trimmed_count"] += 1
            else:
                records.append((types.EVENT_RECORD_REPLACED, self._replaced(key, record)))
                counts["marked_count"] += 1
        for key, earlier in self._trimmed.items():
            if key not in active:
                group, extent = _span_extent(earlier)
                footprint.setdefault(group, []).extend(extent)
                records.append((types.EVENT_RECORD_REPLACED, self._replaced(key, earlier)))
        self._records, self._counts = records, counts
        self._trimmed = {**{k: v for k, v in self._trimmed.items() if k in active}, **trimmed}
        return EntryPlan(base=base, footprint=footprint_of(footprint))

    def write(self, run_id: str) -> None:
        """Append the records of the last plan to run `run_id`; they flush with the commit."""
        writer = self._wal._writer(self._product, run_id)
        for event_type, record in self._records:
            writer.append(event_type, record, meta=record.get("meta") or {}, flush=False)

    def again(self, run_id: str) -> EntryPlan:
        """Plan on a new view and append its records to run `run_id`."""
        found = self.plan()
        self.write(run_id)
        return found

    def counts(self) -> dict[str, Any]:
        """The replaced and trimmed counts of the last plan."""
        return dict(self._counts)

    def _replaced(self, key: str, record: Mapping[str, Any]) -> dict[str, Any]:
        return _replaced_record(record, self._timestamp, self._meta_updates.get(key))


def _replaced_record(
    record: Mapping[str, Any], timestamp: float, meta_update: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """A copy of a span record recorded replaced at `timestamp`, with `meta_update` merged."""
    replaced = dict(record)
    replaced["status"] = "replaced"
    replaced["replaced_at"] = timestamp
    replaced["timestamp"] = timestamp
    if meta_update:
        raw_meta = replaced.get("meta")
        replaced["meta"] = {**(raw_meta if isinstance(raw_meta, dict) else {}), **meta_update}
    return replaced


def _span_extent(record: Mapping[str, Any]) -> tuple[str, list[list[int]]]:
    """The group and the merged inclusive slot ranges a span record holds."""
    meta = record.get("meta")
    group = str((meta if isinstance(meta, dict) else {}).get("group", "") or "")
    payload = record.get("span")
    ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
    return group, normalize_index_ranges(ranges)


def _trimmed_record(record: Mapping[str, Any], left: list[list[int]]) -> dict[str, Any]:
    """A copy of an active span record that keeps only `left`, and its time order."""
    trimmed = dict(record)
    payload = dict(trimmed.get("span") or {})
    payload["time_index_ranges"] = [list(pair) for pair in left]
    payload["timestamps_written"] = sum(last - first + 1 for first, last in left)
    trimmed["span"] = payload
    return trimmed


class ManifestWalWriter:
    """Append run, span, maintenance, and replacement events to the WAL."""

    def __init__(self, repo: Any) -> None:
        self._repo = repo
        # The terminal status this writer last recorded per (product, run id).
        self._ended: dict[tuple[str, str], str] = {}
        # The attempt this writer ended in the ledger layout, and in which state.
        self._ended_attempts: dict[tuple[str, str], tuple[str, str]] = {}
        # Runs whose cached attempt another attempt replaced: each later record refuses
        # until this process starts the run again.
        self._superseded: set[tuple[str, str]] = set()
        # One terminal record of a run at a time in this process: they share its writer.
        self._terminal_locks: dict[tuple[str, str], threading.RLock] = {}
        self._terminal_locks_guard = threading.Lock()

    @contextlib.contextmanager
    def _terminal(self, product: str, run_id: str) -> Iterator[None]:
        """Hold the terminal-record lock of one run for the block."""
        with self._terminal_locks_guard:
            lock = self._terminal_locks.setdefault((product, run_id), threading.RLock())
        with lock:
            yield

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
        record = self._build_run_record(
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            status="started",
            size=size,
            meta=meta,
            slot_range=slot_range,
            slot_group=slot_group,
        )
        self._writer(product, run_id, slot_range=slot_range, slot_group=slot_group).append(
            types.EVENT_RUN_STARTED,
            record,
            meta=record.get("meta") or {},
            flush=True,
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
        refuse_ended: bool = True,
        numbered: bool = True,
        plan: EntryPlan | None = None,
        replan: Callable[[], EntryPlan] | None = None,
        kind: LedgerKind | None = None,
    ) -> None:
        """Record a terminal run state and finalize the run's writer.

        With `refuse_ended`, it reads run.json again first and raises RunAlreadyTerminalError
        when another process ended the run; nothing is written. See `_refuse_terminal_run`.
        In the ledger layout the attempt's entry is the terminal record; `numbered` False
        records a run refused before its first payload write without a number. `plan` and
        `replan` make the entry depend on earlier state, and `kind` names the entry's kind
        (`LedgerRunWriter.finalize`); the layout before the ledger ignores all three.
        Terminal records of one run in this process run one at a time.
        """
        if not is_terminal_status(status):
            raise ManifestError(f"Unsupported terminal run status: {status}")
        with self._terminal(product, run_id):
            self._record_run_terminal(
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
                refuse_ended=refuse_ended,
                numbered=numbered,
                plan=plan,
                replan=replan,
                kind=kind,
            )

    def _record_run_terminal(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        status: str,
        error: str | None,
        slot_range: tuple[int, int] | None,
        slot_group: str | None,
        refuse_ended: bool,
        numbered: bool,
        plan: EntryPlan | None,
        replan: Callable[[], EntryPlan] | None,
        kind: LedgerKind | None,
    ) -> None:
        if refuse_ended:
            self._refuse_terminal_run(product=product, run_id=run_id)
        self._refuse_another_attempt(product=product, run_id=run_id)
        if self._ended_here(product, run_id, status) is not None:
            return
        record = self._build_run_record(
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
        event_type = _TERMINAL_EVENTS[RunState(status)]
        writer = self._writer(
            product,
            run_id,
            resume_existing=True,
            slot_range=slot_range,
            slot_group=slot_group,
        )
        skipped = int(meta.get("timestamps_skipped", 0) or 0)
        if isinstance(writer, LedgerRunWriter):
            try:
                writer.append(event_type, record, meta=record.get("meta") or {})
                writer.finalize(
                    status=status,
                    error=error,
                    timestamps_skipped=skipped,
                    numbered=numbered,
                    plan=plan,
                    replan=replan,
                    kind=kind,
                )
                self._remember_end(product, run_id, writer, writer.recorded_status)
            finally:
                self._drop_unless_pending(product, run_id, writer)
            self._ended[(product, run_id)] = writer.recorded_status
            self._refuse_other_outcome(product, run_id, writer.recorded_status, status)
        else:
            writer.append(event_type, record, meta=record.get("meta") or {}, flush=True)
            writer.finalize(status=status, error=error, timestamps_skipped=skipped)
            self._drop_writer(product, run_id)
        self._ended[(product, run_id)] = status

    def record_run_started_with_replacement(
        self,
        *,
        product: str,
        run_id: str,
        replaces: list[str],
    ) -> None:
        _validate_run_id(run_id)
        record = {
            "replaces": list(replaces),
            "schema_version": SCHEMA_VERSION,
        }
        self._writer(product, run_id, resume_existing=True).append(
            types.EVENT_RUN_STARTED_WITH_REPLACEMENT,
            record,
            meta={},
            flush=True,
        )

    def record_maintenance_started(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
    ) -> None:
        self._validate_maintenance_op(op)
        record = self._build_maintenance_record(
            run_id=run_id,
            op=op,
            status="started",
            scope_meta=scope_meta or {},
        )
        self._writer(product, run_id).append(
            types.EVENT_MAINTENANCE_STARTED,
            record,
            meta=record.get("meta") or {},
            flush=True,
        )

    def record_maintenance_completed(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
    ) -> None:
        self._validate_maintenance_op(op)
        record = self._build_maintenance_record(
            run_id=run_id,
            op=op,
            status="complete",
            scope_meta=scope_meta or {},
        )
        with self._terminal(product, run_id):
            self._refuse_terminal_run(product=product, run_id=run_id)
            self._refuse_another_attempt(product=product, run_id=run_id)
            self._end_maintenance(
                product=product,
                run_id=run_id,
                event_type=types.EVENT_MAINTENANCE_COMPLETED,
                record=record,
                state=RunState.COMPLETE,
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
        self._validate_maintenance_op(op)
        record = self._build_maintenance_record(
            run_id=run_id,
            op=op,
            status="failed",
            scope_meta=scope_meta or {},
            error=error,
        )
        with self._terminal(product, run_id):
            self._refuse_terminal_run(product=product, run_id=run_id)
            self._refuse_another_attempt(product=product, run_id=run_id)
            self._end_maintenance(
                product=product,
                run_id=run_id,
                event_type=types.EVENT_MAINTENANCE_FAILED,
                record=record,
                state=RunState.FAILED,
                error=error,
            )

    def _end_maintenance(
        self,
        *,
        product: str,
        run_id: str,
        event_type: str,
        record: dict[str, Any],
        state: RunState,
        error: str | None = None,
    ) -> None:
        """Record the end of a maintenance run; in the ledger layout it takes a number.

        A completed maintenance run is numbered `maintenance` with an empty footprint. An
        attempt this writer ended in `state` takes the event as an unnumbered segment.
        """
        attempt = self._ended_here(product, run_id, state.value)
        if attempt is not None:
            fs, control = self._repo._control_fs(product)
            append_ended_attempt_event(
                fs,
                control,
                product=product,
                run_id=run_id,
                attempt=attempt,
                event_type=event_type,
                record=record,
            )
            return
        writer = self._writer(product, run_id, resume_existing=True)
        if isinstance(writer, LedgerRunWriter):
            try:
                writer.append(event_type, record, meta=record.get("meta") or {})
                kind = LedgerKind.MAINTENANCE if state is RunState.COMPLETE else LedgerKind.FAILED
                writer.finalize(status=state.value, error=error, kind=kind)
                self._remember_end(product, run_id, writer, writer.recorded_status)
            finally:
                self._drop_unless_pending(product, run_id, writer)
            self._ended[(product, run_id)] = writer.recorded_status
            self._refuse_other_outcome(product, run_id, writer.recorded_status, state.value)
        else:
            writer.append(event_type, record, meta=record.get("meta") or {}, flush=True)
            writer.finalize(status=state.value, error=error)
            self._drop_writer(product, run_id)
        self._ended[(product, run_id)] = state.value

    def record_replacement_committed(
        self,
        *,
        product: str,
        run_id: str,
        replacing_run_id: str,
        replaced_span_keys: list[str],
    ) -> None:
        try:
            run_entry = self._repo._get_run_entry(product=product, run_id=run_id)
        except ControlPlaneCorruptionError:
            raise  # storage could not read the run: the commit cannot be checked for a repeat
        except ManifestError:
            run_entry = None  # no run recorded yet

        # A repeat names no new key and writes nothing; a plan made again adds only new keys.
        recorded: set[str] = set()
        if run_entry is not None:
            for event in self._repo._read_run_events(product, run_entry):
                if str(event.get("event_type", "")) != types.EVENT_REPLACEMENT_COMMITTED:
                    continue
                record = dict(event.get("record") or {})
                if str(record.get("replacing_run_id", "") or "") == replacing_run_id:
                    recorded.update(str(key) for key in record.get("replaced_span_keys") or [])
        new_keys = [key for key in dict.fromkeys(replaced_span_keys) if key not in recorded]
        if run_entry is not None and recorded and not new_keys:
            return

        record = {
            "replacing_run_id": replacing_run_id,
            "replaced_span_keys": new_keys,
            "schema_version": SCHEMA_VERSION,
        }
        self._writer(product, run_id, resume_existing=True).append(
            types.EVENT_REPLACEMENT_COMMITTED,
            record,
            meta={},
            flush=True,
        )

    def record_prior_span_changes(
        self,
        *,
        product: str,
        run_id: str,
        changes: Sequence[tuple[Mapping[str, Any], Sequence[Sequence[int]]]],
        replacement_timestamp: float,
    ) -> None:
        """Append to run `run_id` a copy of each earlier span record with the slots it keeps.

        Each change is `(record, left)`: `left`, inclusive slot ranges, makes an active copy
        holding only them, in the record's time order; no slot left makes a replaced copy.
        The copies take effect with the run's entry and stay when a later run replaces the
        span that wrote over the slots.

        Raises:
            ManifestError: A record is not a span record with a key.
        """
        writer = self._writer(product, run_id, resume_existing=True)
        for record, left in changes:
            if record.get("type") != "span" or not record.get("key"):
                raise ManifestError(f"Not a span record: {record.get('key')!r}")
            kept = normalize_index_ranges([list(pair) for pair in left])
            if kept:
                event_type, copy = types.EVENT_RECORD_UPSERT, _trimmed_record(record, kept)
            else:
                event_type = types.EVENT_RECORD_REPLACED
                copy = _replaced_record(record, float(replacement_timestamp))
            writer.append(event_type, copy, meta=copy.get("meta") or {}, flush=False)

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
        arrays = coverage.arrays if coverage else []
        ranges = coverage.time_index_ranges if coverage and coverage.time_index_ranges else []
        aligned = coverage.aligned if coverage else True
        state_array = coverage.state_array if coverage else None
        state_deleted_value = (
            coverage.state_deleted_value if coverage else STATE_DELETED_BY_FIRECUBE
        )
        region_spec = coverage.region_spec if coverage else None
        write_strategy = coverage.write_strategy if coverage else None
        time_dim_name = coverage.time_dim_name if coverage else None
        chunk_len_used = coverage.chunk_len_used if coverage else None
        record = build_span_entry(
            run_id=run_id,
            batch_id=batch_id,
            group=group,
            meta=meta or {},
            arrays=arrays,
            time_index_ranges=ranges,
            status=status,
            reason=reason,
            aligned=aligned,
            state_array=state_array,
            state_deleted_value=state_deleted_value,
            region_spec=region_spec,
            write_strategy=write_strategy,
            time_dim_name=time_dim_name,
            chunk_len_used=chunk_len_used,
        )
        event_type = {
            "active": types.EVENT_SPAN_COMMITTED,
            "failed": types.EVENT_SPAN_FAILED,
            "skipped": types.EVENT_SPAN_NOOP,
            "noop": types.EVENT_SPAN_NOOP,
            "replaced": types.EVENT_RECORD_REPLACED,
        }.get(status, types.EVENT_RECORD_UPSERT)
        self._writer(product, run_id, resume_existing=True).append(
            event_type,
            record,
            meta=record.get("meta") or {},
            flush=False,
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
        event_meta = meta or {}
        record = {
            "key": f"{run_id}:schema_verification:{group}",
            "type": types.EVENT_SCHEMA_VERIFICATION,
            "run_id": run_id,
            "group": group,
            "plugin": plugin,
            "schema_hash": schema_hash,
            "verified_at": verified_at,
            "expected_time_count": expected_time_count,
            "meta": event_meta,
        }
        self._writer(product, run_id, resume_existing=True).append(
            types.EVENT_SCHEMA_VERIFICATION,
            record,
            meta=event_meta,
            flush=False,
        )

    def record_index_ensured_event(self, event: IndexEnsuredEvent) -> None:
        record = event.to_dict()
        self._writer(event.product, event.run_id, resume_existing=True).append(
            EVENT_INDEX_ENSURED,
            record,
            meta={},
            flush=False,
        )

    def record_time_coord_consolidation(
        self, *, product: str, event: ConsolidatedTimeCoord
    ) -> None:
        """Append the event to the consolidation run and end it.

        In the ledger layout every consolidation is a new attempt of that run id, numbered
        `maintenance`; before it, the run is resumed and ended again.
        """
        if self._repo._layout(product) is LayoutMode.LEDGER:
            writer = self._writer(product, event.run_id)
            try:
                writer.append(
                    types.EVENT_CONSOLIDATED_TIME_COORD,
                    event.to_dict(),
                    meta={"kind": event.kind},
                )
                cast(LedgerRunWriter, writer).finalize(
                    status=RunState.COMPLETE.value, kind=LedgerKind.MAINTENANCE
                )
            finally:
                self._drop_writer(product, event.run_id)
            self._ended[(product, event.run_id)] = RunState.COMPLETE.value
            return
        self._writer(product, event.run_id, resume_existing=True).append(
            types.EVENT_CONSOLIDATED_TIME_COORD,
            event.to_dict(),
            meta={"kind": event.kind},
            flush=True,
        )
        self._writer(product, event.run_id, resume_existing=True).finalize(status="complete")
        self._repo._writers.pop((product, event.run_id), None)
        self._ended[(product, event.run_id)] = "complete"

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
        if event_type not in (
            EVENT_SLOT_INDEX_MODEL_RECORDED,
            EVENT_SLOT_INDEX_MODEL_VERIFIED,
        ):
            raise ValueError(
                f"event_type must be one of {EVENT_SLOT_INDEX_MODEL_RECORDED!r} or "
                f"{EVENT_SLOT_INDEX_MODEL_VERIFIED!r}, got {event_type!r}"
            )
        record: dict[str, Any] = {
            "identity_hash": identity_hash,
            "model_name": model_name,
        }
        if group is not None:
            record["group"] = group
        self._writer(product, run_id, resume_existing=True).append(
            event_type,
            record,
            meta=meta or {},
            flush=False,
        )

    def abandon_run(
        self,
        *,
        product: str,
        run_id: str,
        reason: str,
        meta: dict[str, Any] | None = None,
        refuse_damaged: bool = True,
    ) -> dict[str, Any]:
        """Record a started or damaged run as abandoned; a terminal run keeps its status.

        A run whose run.json records a terminal status is damaged, and abandoned, when its
        segments do not parse. A damaged run gets a fresh run.json recording `abandoned`.
        With `refuse_damaged`, a damaged run keeps its bytes and returns status `damaged`.
        In the ledger layout see `_abandon_attempt`.
        """
        if self._repo._layout(product) is LayoutMode.LEDGER:
            outcome = self._abandon_attempt(
                product=product, run_id=run_id, reason=reason, refuse_damaged=refuse_damaged
            )
            if outcome is not None:
                return outcome
        info, run_entry = self._repo._read_run(product=product, run_id=run_id)
        if info.is_terminal or (refuse_damaged and info.is_damaged):
            self._repo.log.debug(
                "run %s for %s is terminal or refused as damaged (status=%s), skipping abandon",
                run_id,
                product,
                info.status,
            )
            return {"product": product, "run_id": run_id, "status": info.status, "abandoned": False}

        terminal_meta = dict(meta or {})
        terminal_meta.setdefault("operation", "abandon_run")
        terminal_meta.setdefault("reason", reason)
        # The abandon read the run above and a damaged run must be abandonable, so its own
        # write does not read the record again.
        self.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=str(
                run_entry.get("output_path")
                or run_entry.get("run_uri")
                or self._repo.get_product_root_uri(product)
            ),
            output_format=str(run_entry.get("output_format") or "control"),
            size=classify_entry(run_entry).size,
            meta=terminal_meta,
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

    def _abandon_attempt(
        self, *, product: str, run_id: str, reason: str, refuse_damaged: bool
    ) -> dict[str, Any] | None:
        """Abandon the attempt `run.json` names: tombstone, number, read back, then `run.json`.

        The ledger's hook, which may write the checkpoint, runs after the `run.json` rewrite
        (`after_abandon`). A terminal run keeps its status. A marker that is gone means nothing is abandoned: the
        record is finished from the winning entry, or the attempt that left no marker is
        numbered abandoned. A damaged record gets every marker of the run tombstoned and a
        fresh `run.json`. Returns None for a run recorded before the ledger layout.

        Raises:
            ManifestError: The run is not recorded for the product.
            RunAlreadyTerminalError: The attempt completed before the abandon; nothing more
                is written.
        """
        entry = self._repo._get_run_entry(product=product, run_id=run_id)
        fs, control = self._repo._control_fs(product)
        run_meta = control.join(types.RUNS_DIRNAME, run_id, "run.json")
        ledger = self._repo.ledger(product)
        found = read_run_record(fs, run_meta, run_id)
        judged = classify_entry(entry)
        if judged.is_damaged or found is None or found.record.is_damaged:
            if refuse_damaged:
                return self._abandon_result(product, run_id, RunState.DAMAGED, abandoned=False)
            return self._abandon_damaged(product, run_id, reason, entry, found)
        attempt = found.attempt
        if found.record.is_terminal:
            return self._abandon_result(product, run_id, found.record.state, abandoned=False)
        if attempt is None:
            # A record without an attempt was written before the ledger layout.
            return self._abandon_legacy(product, run_id, reason, found)
        control_fs = cast(Any, fs)
        view = tombstone(control_fs, ledger, control, run_id, attempt)
        if view is None:
            winner = winners(ledger.entries()).get((run_id, attempt))
            if winner is not None and winner.state is not None:
                rewrite_attempt_record(
                    fs,
                    run_meta,
                    run_id=run_id,
                    attempt=attempt,
                    change=attempt_record_change(winner.state, ledger_number=winner.n),
                )
                return self._abandon_result(product, run_id, winner.state, abandoned=False)
        settled = number_abandon(ledger, view, run_id, attempt)
        try:
            if settled.outcome is AbandonOutcome.COMPLETED_FIRST:
                winner = settled.winner
                raise types.RunAlreadyTerminalError(
                    Message(
                        "Run {run_id} of {product} completed before the abandon: ledger entry "
                        "{n} completes it, so the abandon changes nothing.",
                        run_id=run_id,
                        product=product,
                        n=winner.n if winner is not None else "unknown",
                    )
                )
            self._write_abandon_segment(product, run_id, attempt, entry, reason)
            rewrite_attempt_record(
                fs,
                run_meta,
                run_id=run_id,
                attempt=attempt,
                change=attempt_record_change(RunState.ABANDONED, ledger_number=None, error=reason),
            )
        finally:
            after_abandon(ledger, settled)
        return self._abandon_result(product, run_id, RunState.ABANDONED, abandoned=True)

    def _write_abandon_segment(
        self, product: str, run_id: str, attempt: str, entry: dict[str, Any], reason: str
    ) -> None:
        """Record the abandon as the attempt's last segment, `events-<attempt>-abandon.jsonl`.

        It sorts after the attempt's numbered segments, so a torn tail before it stays
        recoverable. The ledger entry, not this segment, ends the attempt; a failure only logs.
        """
        fs, control = self._repo._control_fs(product)
        record = self._build_run_record(
            run_id=run_id,
            output_path=str(entry.get("output_path") or entry.get("run_uri") or ""),
            output_format=str(entry.get("output_format") or "control"),
            status=RunState.ABANDONED.value,
            size=classify_entry(entry).size,
            meta={"operation": "abandon_run", "reason": reason},
            error=reason,
        )
        event = types.ChunkEvent(
            event_id=f"{run_id}:abandon:{attempt}",
            event_type=types.EVENT_RUN_ABANDONED,
            product=product,
            run_id=run_id,
            timestamp=time.time(),
            record=record,
            meta=dict(record.get("meta") or {}),
        )
        data = (json.dumps(event.to_dict(), separators=(",", ":")) + "\n").encode("utf-8")
        uri = control.join(types.RUNS_DIRNAME, run_id, f"events-{attempt}-abandon.jsonl")
        try:
            cast(Any, fs).create_if_absent(uri, data)
        except FileExistsError:
            return
        except Exception as exc:
            self._repo.log.warning("Abandon segment of run %s not written: %s", run_id, exc)

    def _abandon_legacy(
        self, product: str, run_id: str, reason: str, found: RunRecordSnapshot
    ) -> dict[str, Any]:
        """Abandon a started run whose intact `run.json` was written before the ledger layout.

        Each marker of the run is tombstoned and its abandon numbered; then the record
        follows, as `record_legacy_abandon` writes it.
        """
        fs, control = self._repo._control_fs(product)
        ledger = self._repo.ledger(product)
        attempts = [attempt for rid, attempt in list_markers(fs, control) if rid == run_id]
        settled: list[Settled] = []
        try:
            for attempt in attempts:
                view = tombstone(fs, ledger, control, run_id, attempt)
                if view is not None:
                    settled.append(number_abandon(ledger, view, run_id, attempt))
            self.record_legacy_abandon(
                product=product,
                run_id=run_id,
                reason=reason,
                found=found,
                attempt=attempts[-1] if attempts else LEGACY_ATTEMPT,
            )
        finally:
            for done in settled:
                after_abandon(ledger, done)
        return self._abandon_result(product, run_id, RunState.ABANDONED, abandoned=True)

    def record_legacy_abandon(
        self,
        *,
        product: str,
        run_id: str,
        reason: str,
        found: RunRecordSnapshot,
        attempt: str,
    ) -> None:
        """Record in `run.json` and the segments the abandon of a run started before the ledger.

        As an abandon did before the ledger: one more segment holds the `run_abandoned` event,
        now named for `attempt`, and `run.json` records the run abandoned, by compare-and-swap
        against `found`, naming `attempt`. The abandon's ledger entry is the caller's.

        Raises:
            PreconditionFailed: `run.json` changed since `found` was read; it keeps its bytes.
        """
        fs, control = self._repo._control_fs(product)
        payload = dict(found.record.payload or {})
        self._append_abandon_event(product, run_id, reason, found.record.size, attempt)
        now = time.time()
        payload.update(
            status=RunState.ABANDONED.value,
            parts=found.record.parts + 1,
            events=found.record.events + 1,
            updated_at=now,
            completed_at=now,
            error=reason,
            timestamps_skipped=found.record.timestamps_skipped,
            run_uri=self._repo._resolver_uri(product, run_id),
            run_stale_threshold_s=self._repo.run_stale_threshold_s,
            attempt=attempt,
        )
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        run_meta = control.join(types.RUNS_DIRNAME, run_id, "run.json")
        cast(Any, fs).compare_replace(run_meta, found.validator, data)

    def _append_abandon_event(
        self, product: str, run_id: str, reason: str, size: int, attempt: str
    ) -> None:
        """Append the `run_abandoned` event of an abandon as the next segment of `attempt`."""
        fs, control = self._repo._control_fs(product)
        record = self._build_run_record(
            run_id=run_id,
            output_path=self._repo.get_product_root_uri(product),
            output_format="control",
            status=RunState.ABANDONED.value,
            size=size,
            meta={"operation": "abandon_run", "reason": reason},
            error=reason,
        )
        append_ended_attempt_event(
            fs,
            control,
            product=product,
            run_id=run_id,
            attempt=attempt,
            event_type=types.EVENT_RUN_ABANDONED,
            record=record,
        )

    def _abandon_damaged(
        self,
        product: str,
        run_id: str,
        reason: str,
        entry: dict[str, Any],
        found: Any,
    ) -> dict[str, Any]:
        """Abandon a run whose record is damaged: each marker, the event, then a fresh `run.json`.

        The `run_abandoned` event goes in one more segment of the run's last attempt, as
        `record_legacy_abandon` writes it, so every abandon of an old run leaves that event.
        """
        fs, control = self._repo._control_fs(product)
        ledger = self._repo.ledger(product)
        attempts = [attempt for rid, attempt in list_markers(fs, control) if rid == run_id]
        settled: list[Settled] = []
        try:
            for attempt in attempts:
                view = tombstone(fs, ledger, control, run_id, attempt)
                if view is not None:
                    settled.append(number_abandon(ledger, view, run_id, attempt))
            self._write_damaged_abandon(product, run_id, reason, entry, found, attempts)
        finally:
            for done in settled:
                after_abandon(ledger, done)
        return self._abandon_result(product, run_id, RunState.ABANDONED, abandoned=True)

    def _write_damaged_abandon(
        self,
        product: str,
        run_id: str,
        reason: str,
        entry: dict[str, Any],
        found: Any,
        attempts: list[str],
    ) -> None:
        """Write the `run_abandoned` event and the fresh `run.json` of a damaged run's abandon."""
        fs, control = self._repo._control_fs(product)
        record = classify_entry(entry)
        last = attempts[-1] if attempts else LEGACY_ATTEMPT
        self._append_abandon_event(product, run_id, reason, record.size, last)
        now = time.time()
        payload: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "product": product,
            "run_id": run_id,
            "status": RunState.ABANDONED.value,
            "parts": record.parts + 1,
            "events": record.events + 1,
            "started_at": record.started_at or now,
            "updated_at": now,
            "completed_at": now,
            "run_uri": str(entry.get("run_uri") or ""),
            "run_stale_threshold_s": self._repo.run_stale_threshold_s,
            "error": reason,
        }
        payload["attempt"] = last
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        run_meta = control.join(types.RUNS_DIRNAME, run_id, "run.json")
        writes = cast(Any, fs)
        if found is None:
            writes.create_if_absent(run_meta, data)
        else:
            writes.compare_replace(run_meta, found.validator, data)

    @staticmethod
    def _abandon_result(
        product: str, run_id: str, state: RunState, *, abandoned: bool
    ) -> dict[str, Any]:
        return {"product": product, "run_id": run_id, "status": state.value, "abandoned": abandoned}

    def mark_chunks_replaced(
        self,
        chunk_keys: list[str],
        product: str,
        replacement_timestamp: float,
        *,
        meta_updates_by_key: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Record each active record of `chunk_keys` replaced, in one run; see `record_span_removals`."""
        return self.record_span_removals(
            product=product,
            removals=dict.fromkeys(chunk_keys),
            replacement_timestamp=replacement_timestamp,
            meta_updates_by_key=meta_updates_by_key,
        )

    def record_span_removals(
        self,
        *,
        product: str,
        removals: Mapping[str, Sequence[Sequence[int]] | None],
        replacement_timestamp: float,
        meta_updates_by_key: Mapping[str, Mapping[str, Any]] | None = None,
        kind: LedgerKind = LedgerKind.REPLACE,
        view: tuple[int, list[Any]] | None = None,
        generations: Mapping[str, Generation | None] | None = None,
    ) -> dict[str, Any]:
        """Record the removal of slots from active records, in one maintenance run.

        `removals` maps a key to the inclusive slot ranges removed from its span, or to None
        to remove it whole. A span with slots left is trimmed to them; any other is recorded
        replaced, with `meta_updates_by_key` merged into its meta. A key that is not active
        is left. In the ledger layout the run's entry, of `kind`, depends on the records it
        read: it is planned on the head read before them and planned again when a newer
        entry changes one of the spans. `view`, a head and the records read at it, serves the
        first plan instead of a new read. With `generations` (see `refuse_changed_records`),
        a plan on a new view refuses a changed planned key instead of removing its new
        record, and a supplied view is checked against the store before the run starts,
        whichever slots changed. Returns `marked_count` (replaced) and `trimmed_count`.

        Raises:
            ManifestError: The entry was planned again too often; the run is recorded failed.
            StalePlanError: With `generations`, a planned key's record changed; a started run
                is recorded failed.
        """
        # The plan reads the view of the layout the run writes in: upgrade before it.
        self._repo.open_for_writing(product)
        removal = _RemovalPlanner(
            self,
            product=product,
            removals=removals,
            replacement_timestamp=float(replacement_timestamp),
            meta_updates_by_key=meta_updates_by_key or {},
            view=view,
            generations=generations,
        )
        first = removal.plan()
        if generations is not None and view is not None:
            # A supplied view is the plan's own: check the store now, whatever slots changed.
            self._refuse_changed_since(product, view[0], generations)
        if not removal.writes:
            return {"marked_count": 0, "trimmed_count": 0}
        run_id = f"maintenance-{uuid.uuid4().hex}"
        common: dict[str, Any] = {
            "product": product,
            "run_id": run_id,
            "output_path": self._repo.get_product_root_uri(product),
            "output_format": "control",
            "size": 0,
            "meta": {"plugin": "firecube.chunks", "operation": "replace"},
        }
        self._repo.record_run_started(**common)
        removal.write(run_id)
        try:
            self.record_run_terminal(
                **common,
                status="complete",
                plan=first,
                replan=lambda: removal.again(run_id),
                kind=kind,
            )
        except (ReplanLimitError, StalePlanError) as exc:
            self.record_run_terminal(**common, status="failed", error=str(exc))
            raise
        return removal.counts()

    def _refuse_changed_since(
        self, product: str, base: int, generations: Mapping[str, Generation | None]
    ) -> None:
        """Refuse when a planned key changed after ledger head `base`; an unchanged head reads no record.

        Raises:
            StalePlanError: A planned key's active record is not its planned generation.
        """
        repo = self._repo
        ledger = repo._layout(product) is LayoutMode.LEDGER
        with repo.run_entries_cache_scope():
            if ledger and repo.ledger_view(product).head == base:
                return
            chunks = repo.list_chunks(product=product, include_replaced=False)
            if _misses_planned_key(generations, chunks):
                chunks += repo.list_chunks(product=product, chunk_type="run")
        refuse_changed_records(product, generations, chunks)

    def remove_from_manifest(
        self,
        chunks_to_remove: list[Any],
        *,
        base: int | None = None,
        generations: Mapping[str, Generation | None] | None = None,
    ) -> tuple[int, int]:
        """Record each chunk replaced; with `base`, the chunks are the view read at that head.

        A first plan on that view reads no state again; the commit still reads every entry
        after `base` and plans again when one changes these spans. With `generations` a plan
        on a new view refuses a changed planned key (`record_span_removals`).
        """
        if not chunks_to_remove:
            return 0, 0
        product = chunks_to_remove[0].product
        marker_timestamp = time.time()
        chunk_keys = [chunk.key for chunk in chunks_to_remove]
        if base is None and generations is None:
            result = self.mark_chunks_replaced(chunk_keys, product, marker_timestamp)
        else:
            result = self.record_span_removals(
                product=product,
                removals=dict.fromkeys(chunk_keys),
                replacement_timestamp=marker_timestamp,
                view=None if base is None else (base, list(chunks_to_remove)),
                generations=generations,
            )
        removed_size = sum(int(chunk.size or 0) for chunk in chunks_to_remove)
        return result.get("marked_count", 0), removed_size

    def _writer(
        self,
        product: str,
        run_id: str,
        *,
        resume_existing: bool = False,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> RunEventWriter:
        """Return the cached writer of the run, or a new one that joins or starts an attempt.

        `resume_existing` joins the attempt `run.json` names; a run whose attempt another one
        replaced refuses instead. A new attempt checks the run id before it writes anything.
        That covers a new writer without `resume_existing` and one with it for a run that has
        no record. A recorded run keeps the id it was recorded with.

        Raises:
            RunAlreadyTerminalError: `resume_existing` and the run's attempt was replaced.
            ValueError: The run id of a new attempt is not valid; nothing is written.
        """
        key = (product, run_id)
        if resume_existing and key in self._superseded:
            raise self._superseded_error(product, run_id)
        if not resume_existing:
            _validate_run_id(run_id)
        elif key not in self._repo._writers:
            self._require_valid_or_recorded(product, run_id)
        self._repo._ensure_product_control_root(product)
        writer = self._repo._writers.get(key)
        if writer is not None:
            return writer

        if self._repo._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._repo._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        control_path_uri, control_uri = self._repo._resolver(product)
        # Before the run's first write: a store written before the ledger is upgraded first.
        layout = self._repo.open_for_writing(product)
        resume_meta = None
        if resume_existing:
            resume_meta = self._resume_meta_for_run(
                product=product,
                run_id=run_id,
                control_path=control_path_uri,
                control_uri=control_uri,
            )
        if layout is LayoutMode.LEGACY:
            writer: RunEventWriter = RunEventWriter(
                fs=self._repo._fs,
                control_uri=control_path_uri,
                product=product,
                run_id=run_id,
                resume_meta=resume_meta,
                run_stale_threshold_s=self._repo.run_stale_threshold_s,
                slot_range=slot_range,
                slot_group=slot_group,
            )
        else:
            writer = LedgerRunWriter(
                fs=self._repo._fs,
                control_uri=control_path_uri,
                product=product,
                run_id=run_id,
                resume_meta=resume_meta,
                run_stale_threshold_s=self._repo.run_stale_threshold_s,
                slot_range=slot_range,
                slot_group=slot_group,
                # The first write of a fresh store is its `schema.json`, after the label check.
                before_start=lambda: self._require_ledger_layout(product, control_path_uri),
                after_numbered=self._repo.checkpoint_hook(product),
            )
        if not resume_existing:
            # This process started the run again, in an attempt of its own.
            self._superseded.discard(key)
        self._repo._writers[key] = writer
        return writer

    def _require_ledger_layout(self, product: str, control: StorageUri) -> None:
        """Create `schema.json` v3 on a fresh store; refuse a store that turned out otherwise."""
        found = open_layout_for_writing(cast(Any, self._repo._fs), control)
        if found is not LayoutMode.LEDGER:
            raise ManifestError(
                f"The control plane of {product} changed its layout while a run started; "
                "start the run again."
            )
        self._repo._layouts[product] = found

    def _remember_end(
        self, product: str, run_id: str, writer: LedgerRunWriter, status: str
    ) -> None:
        if writer.attempt is not None:
            self._ended_attempts[(product, run_id)] = (writer.attempt, status)

    def _ended_here(self, product: str, run_id: str, status: str) -> str | None:
        """Return the attempt `run.json` names when this writer ended it in `status`.

        Such a second terminal record of the ledger layout takes no number: the first
        terminal entry of the attempt stands. Another status, or an attempt this writer
        did not end, returns None and is recorded, or refused, as before.
        """
        ended = self._ended_attempts.get((product, run_id))
        if ended is None or ended[1] != status:
            return None
        fs, control = self._repo._control_fs(product)
        found = read_run_record(fs, control.join(types.RUNS_DIRNAME, run_id, "run.json"), run_id)
        return ended[0] if found is not None and found.attempt == ended[0] else None

    def _drop_unless_pending(self, product: str, run_id: str, writer: LedgerRunWriter) -> None:
        """Forget the writer, unless its terminal entry may exist unsettled: it keeps the token."""
        if not writer.pending:
            self._drop_writer(product, run_id)

    @staticmethod
    def _refuse_other_outcome(product: str, run_id: str, recorded: str, asked: str) -> None:
        """Raise when an earlier entry of the attempt decided another outcome than `asked`.

        Raises:
            RunCompletedFirstError: The attempt's completion took effect first.
            RunAlreadyTerminalError: Another earlier outcome of the attempt took effect.
        """
        if recorded == asked:
            return
        message = Message(
            "Run {run_id} of {product} is {recorded} by an earlier ledger entry of its attempt, "
            "so it is not recorded {asked}.",
            run_id=run_id,
            product=product,
            recorded=recorded,
            asked=asked,
        )
        if recorded == RunState.COMPLETE.value:
            raise types.RunCompletedFirstError(message)
        raise types.RunAlreadyTerminalError(message)

    def _drop_writer(self, product: str, run_id: str) -> None:
        """Forget the cached writer of a run and release what it holds."""
        writer = self._repo._writers.pop((product, run_id), None)
        if writer is not None:
            writer.close()

    def _refuse_another_attempt(self, *, product: str, run_id: str) -> None:
        """Refuse a terminal record of a run whose attempt in this process another one replaced.

        A restart took the run over after it abandoned this attempt; the refusal writes nothing.
        """
        if (product, run_id) in self._superseded or self._supersede_if_replaced(product, run_id):
            raise self._superseded_error(product, run_id)

    def _supersede_if_replaced(self, product: str, run_id: str) -> bool:
        """Return True when `run.json` names another attempt than the cached writer's.

        The writer is then dropped, and the run refuses each later record until this process
        starts it again.
        """
        writer = self._repo._writers.get((product, run_id))
        if not isinstance(writer, LedgerRunWriter) or writer.attempt is None:
            return False
        fs, control = self._repo._control_fs(product)
        found = read_run_record(fs, control.join(types.RUNS_DIRNAME, run_id, "run.json"), run_id)
        if found is None or (found.attempt or LEGACY_ATTEMPT) == writer.attempt:
            return False
        self._superseded.add((product, run_id))
        self._drop_writer(product, run_id)
        return True

    @staticmethod
    def _superseded_error(product: str, run_id: str) -> RunAlreadyTerminalError:
        return RunAlreadyTerminalError(
            Message(
                "Run {run_id} of {product} was started again by another attempt, which "
                "abandoned this one, so this process records no outcome for it.",
                run_id=run_id,
                product=product,
            )
        )

    def _require_valid_or_recorded(self, product: str, run_id: str) -> None:
        """Refuse an invalid run id that has no record; a recorded run keeps the id it has.

        A resumed write starts a new attempt when the run has no record, so such an id is
        checked before the first write. The check only reads.

        Raises:
            ValueError: The run id is invalid and the run has no record.
        """
        try:
            _validate_run_id(run_id)
        except ValueError:
            self._repo._ensure_bound()
            resolver = self._repo._resolver
            assert resolver is not None and self._repo._wal_reader is not None
            control_path, control_uri = resolver(product)
            recorded = self._repo._wal_reader.read_run_entry(
                product=product,
                run_dir=control_path.join(types.RUNS_DIRNAME, run_id),
                run_uri=control_uri.join(types.RUNS_DIRNAME, run_id).to_str(),
            )
            if recorded is None:
                raise

    def _resume_meta_for_run(
        self,
        *,
        product: str,
        run_id: str,
        control_path: StorageUri,
        control_uri: StorageUri,
    ) -> dict[str, Any] | None:
        run_dir = control_path.join(types.RUNS_DIRNAME, run_id)
        run_uri = control_uri.join(types.RUNS_DIRNAME, run_id).to_str()
        self._repo._ensure_bound()
        assert self._repo._wal_reader is not None
        resume_meta = self._repo._wal_reader.read_run_entry(
            product=product, run_dir=run_dir, run_uri=run_uri
        )
        if resume_meta is not None:
            slot_range = resume_meta.get("slot_range")
            slot_group = resume_meta.get("slot_group")
            if slot_range is None or slot_group is None:
                parsed_range, parsed_group = parse_pod_run_id_slot(run_id)
                if slot_range is None and parsed_range is not None:
                    resume_meta["slot_range"] = [parsed_range[0], parsed_range[1]]
                if slot_group is None and parsed_group is not None:
                    resume_meta["slot_group"] = parsed_group
        return resume_meta

    def _refuse_terminal_run(self, *, product: str, run_id: str) -> None:
        """Raise RunAlreadyTerminalError when run.json, read again, records a terminal status.

        The cached writer never sees another process's record, and its flush rewrites run.json.
        A terminal status this writer recorded itself passes, as does a run with no record at all.
        A refusal drops the cached writer and writes nothing. When `run.json` names another
        attempt than that writer's, each later record of the run refuses too.
        Raises ControlPlaneCorruptionError when the run is damaged, such as a run.json that is
        missing beside the run's event segments or that holds a non-numeric `updated_at`:
        its status cannot be trusted, so its cached writer must not flush.
        """
        try:
            entry = self._repo._get_run_entry(product=product, run_id=run_id)
        except ControlPlaneCorruptionError:
            self._drop_writer(product, run_id)
            raise
        except ManifestError:
            return  # no run.json and no segments: no other process has ended this run
        record = classify_entry(entry)
        if record.is_damaged:
            self._drop_writer(product, run_id)
            raise ControlPlaneCorruptionError(
                Message(
                    "The record of run {run_id} of {product} is damaged: {damage}, so this "
                    "process records no outcome for it.",
                    run_id=run_id,
                    product=product,
                    damage=describe_damage(record.reason),
                )
            )
        if not record.is_terminal or self._ended.get((product, run_id)) == record.state:
            return
        if not self._supersede_if_replaced(product, run_id):
            self._drop_writer(product, run_id)
        if record.state is RunState.ABANDONED:
            message = Message(
                "Run {run_id} of {product} was abandoned by another process, so this process "
                "records no outcome for it.",
                run_id=run_id,
                product=product,
            )
        else:
            message = Message(
                "Run {run_id} of {product} was finished by another process and is recorded "
                "{status}, so this process records no outcome for it.",
                run_id=run_id,
                product=product,
                status=record.state.value,
            )
        raise RunAlreadyTerminalError(message)

    @staticmethod
    def _validate_maintenance_op(op: str) -> None:
        if op not in MAINTENANCE_OPS:
            raise ManifestError(
                f"Unsupported maintenance op: {op!r}. Allowed: {sorted(MAINTENANCE_OPS)}"
            )

    @staticmethod
    def _build_maintenance_record(
        *,
        run_id: str,
        op: str,
        status: str,
        scope_meta: dict[str, Any],
        error: str | None = None,
    ) -> dict[str, Any]:
        scope_payload = dict(scope_meta or {})
        meta_payload = {
            **scope_payload,
            "run_id": run_id,
            "kind": MAINTENANCE_KIND,
            "op": op,
        }
        maintenance_payload: dict[str, Any] = {
            "op": op,
            "kind": MAINTENANCE_KIND,
            "scope": scope_payload,
        }
        if error:
            maintenance_payload["error"] = error
        return {
            "key": f"run_{run_id}",
            "type": "run",
            "size": 0,
            "timestamp": time.time(),
            "status": status,
            "meta": meta_payload,
            "maintenance": maintenance_payload,
            "schema_version": SCHEMA_VERSION,
        }

    @staticmethod
    def _build_run_record(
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
        payload: dict[str, Any] = {
            "key": f"run_{run_id}",
            "type": "run",
            "size": int(size),
            "timestamp": time.time(),
            "status": status,
            "meta": {**dict(meta), "run_id": run_id},
            "run": {
                "output_path": output_path,
                "output_format": output_format,
            },
            "schema_version": SCHEMA_VERSION,
        }
        if error:
            payload["run"]["error"] = error
        if slot_range is not None:
            payload["slot_range"] = [int(slot_range[0]), int(slot_range[1])]
        if slot_group is not None:
            payload["slot_group"] = slot_group
        return payload
