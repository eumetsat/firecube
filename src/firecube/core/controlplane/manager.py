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

"""ChunkManager facade for Firecube chunk state under the `.firecube/` control-plane root."""

from __future__ import annotations

# pyright: reportCallIssue=false, reportAttributeAccessIssue=false
import contextlib
import contextvars
import hashlib
import json
import logging
import random
import shutil
import threading
import time
import uuid
from collections.abc import Callable, Collection, Generator, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from types import MappingProxyType, TracebackType
from typing import TYPE_CHECKING, Any, Literal, cast

from firecube.core.config import StorageConfig
from firecube.core.controlplane._checkpoint import (
    CheckpointDamageError,
    Scope,
    entry_needed,
    group_cover,
    group_family,
    may_move,
)
from firecube.core.controlplane._ledger import (
    ATTEMPT_STALE_S,
    AbandonOutcome,
    EntryPlan,
    LayoutMode,
    MarkerView,
    after_abandon,
    attempt_record_change,
    list_markers,
    marker_uri,
    read_marker,
    read_run_record,
    rewrite_attempt_record,
    settle_attempt,
)
from firecube.core.controlplane._paths import _validate_run_id, run_dir_for
from firecube.core.controlplane._run_state import (
    LEDGER_WINDOW,
    RunState,
    classify_entry,
    describe_damage,
    is_damaged_status,
)
from firecube.core.controlplane._wal_reader import RunReadError
from firecube.core.controlplane.claims import ClaimHandle, ClaimLossLatch, reporting_claim_loss
from firecube.core.controlplane.deletion import DeletionEngine
from firecube.core.controlplane.events import ConsolidatedTimeCoord
from firecube.core.controlplane.product_label import (
    labels_left_after_removal,
    recorded_product_label,
    stamp_product_label,
)
from firecube.core.controlplane.ranges import merge_index_ranges
from firecube.core.controlplane.repo import (
    ClaimOwner,
    ManifestRepository,
    MarkedAttempt,
    _owner_candidates,
)
from firecube.core.controlplane.types import (
    ARCHIVE_CREATE_JOURNAL_KIND,
    ARCHIVE_CREATE_RUN_PREFIX,
    CONTROL_DIRNAME,
    INDEX_CURRENT_FILENAME,
    INDEX_DIRNAME,
    METADATA_REVISION_RUN_PREFIX,
    RESOLVED_INDEX_ATTR,
    RESOLVED_INDEX_IDENTITY_HASH_ATTR,
    RUN_JOURNAL_FILENAME,
    RUN_JOURNAL_SCHEMA_VERSION,
    RUNS_DIRNAME,
    SCHEMA_FILENAME,
    SLOT_INDEX_CURRENT_FILENAME,
    SLOT_INDEX_DIRNAME,
    SNAPSHOT_RESTORE_RUN_PREFIX,
    TIME_COORD_CONSOLIDATION_RUN_ID,
    AbandonSweepResult,
    ClaimInfo,
    ClearSweepResult,
    DeletionPlan,
    IndexEnsuredEvent,
    Inventory,
    KeyWrite,
    ResolvedIndexRecord,
    RunInfo,
    RunProducer,
    SlotIndexModelRecord,
    SpanCoverage,
    SpanInfo,
    UnfinishedRuns,
    WriteDomain,
    canonical_index_bytes,
    exclusive_maintenance_domain,
    run_admission_domain,
    scopes_meet,
)
from firecube.core.errors import (
    ClaimConflictError,
    ClaimLostError,
    ConfigurationError,
    ControlPlaneCorruptionError,
    FirecubeError,
    LegacyIndexRecordError,
    ManifestError,
    Message,
    Operation,
    Placeholder,
    ProductLabelConflictError,
    ProductLabelMismatchError,
    ProductUnderMaintenanceError,
    ResolvedIndexAttrsConflictError,
    ResolvedIndexClaimTimeoutError,
    ResolvedIndexConflictError,
    _restore_with_fields,
)
from firecube.core.filesystem import StorageFilesystem
from firecube.core.filesystem.protocol import StorageFilesystemFull
from firecube.core.slot_index import SLOT_INDEX_MODEL_IDENTITY_HASH_ATTR
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.guard._unit_locks import _store_identity
from firecube.core.zarr.guard.metadata_authority import (
    HeldClaim,
    MetadataScope,
    adopt_held_claim,
    ensure_group,
    hold_authority,
    set_attributes,
)

if TYPE_CHECKING:
    from firecube.core.controlplane._wal_writer import Generation

    # Methods import the snapshot module: it imports core.zarr.metadata_documents, which imports
    # this package, so a module-level import would be circular.
    from firecube.core.controlplane.metadata_snapshots import (
        Snapshot,
        SnapshotConsistency,
        SnapshotDiff,
        SnapshotRecord,
    )
    from firecube.core.controlplane.releases import ReleaseVerification, StoredRelease
    from firecube.core.zarr.metadata_documents import MetadataDocument

log = logging.getLogger(__name__)

RUN_ADMISSION_HOLDER_LIMIT_S = 120.0
"""How long one holder may keep the run admission claim before a waiting start gives up."""

RUN_ADMISSION_LEAK_DEADLINE_S = 120.0
"""How long the watchdog of one admission record create lets that record stand before it ends it."""

_RUN_ADMISSION_FIRST_BACKOFF_S = 0.05
_RUN_ADMISSION_MAX_BACKOFF_S = 1.0
_RUN_ADMISSION_RETIRE_TRIES = 5

# The claim a winner holds while it mirrors; unset for the Row-1 losers.
_HELD_CLAIM: contextvars.ContextVar[HeldClaim | None] = contextvars.ContextVar(
    "firecube_held_mirror_claim", default=None
)


def _format_duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        return f"{seconds / 60:.0f}m"
    if seconds < 86400:
        return f"{seconds / 3600:.0f}h {(seconds % 3600) / 60:.0f}m"
    return f"{seconds / 86400:.0f}d {(seconds % 86400) / 3600:.0f}h"


def _slice_dedupe_key(
    product: str, span_meta: dict[str, Any], slot_ranges: tuple[tuple[int, int], ...]
) -> tuple[Any, ...] | None:
    """The slice two duplicate active spans share: group, time bounds and the slots they store."""
    group = span_meta.get("group")
    t_min = span_meta.get("time_min")
    t_max = span_meta.get("time_max")
    if group is None or t_min is None or t_max is None:
        return None
    return (product, group, t_min, t_max, slot_ranges)


def _wanted_meta(meta: dict[str, Any] | None, **values: str | None) -> dict[str, Any] | None:
    """Add each value that is not None to `meta`; None when one contradicts `meta`."""
    wanted = dict(meta or {})
    for name, value in values.items():
        if value is None:
            continue
        if wanted.get(name, value) != value:
            return None
        wanted[name] = value
    return wanted


def _has_active_span_slice_collision(chunks: list[SpanInfo]) -> bool:
    """Return ``True`` when two or more active spans share a slice key.

    Pre-scan used to decide whether the caller needs to build the
    ``(product, run_id) -> started_at`` lookup at all. Without a collision
    ``_dedupe_active_spans`` is a no-op and the lookup is unused, so we
    can skip the ``list_runs`` WAL read entirely.
    """
    seen: set[tuple[str, Any, Any, Any]] = set()
    for chunk in chunks:
        if chunk.chunk_type != "span" or chunk.status != "active":
            continue
        meta = chunk.meta or {}
        key = _slice_dedupe_key(chunk.product, meta, chunk.slot_ranges)
        if key is None:
            continue
        if key in seen:
            return True
        seen.add(key)
    return False


def _overlapping_active_spans(chunks: Iterable[SpanInfo]) -> list[tuple[SpanInfo, SpanInfo]]:
    """Return each pair of active spans of one product and group that store a common slot.

    Run it before `_dedupe_active_spans`, which hides one of two spans of the same slice.
    Each pair is ordered by record time, older first; pairs are ordered by group and first slot.
    """
    by_group: dict[tuple[str, str], list[tuple[int, int, SpanInfo]]] = {}
    for chunk in chunks:
        group = (chunk.meta or {}).get("group")
        if chunk.chunk_type != "span" or not chunk.is_active or not isinstance(group, str):
            continue
        for start, stop in chunk.slot_ranges:
            by_group.setdefault((chunk.product, group), []).append((start, stop, chunk))
    pairs: list[tuple[SpanInfo, SpanInfo]] = []
    seen: set[tuple[str, str, str]] = set()
    for (product, _group), ranges in sorted(by_group.items(), key=lambda item: item[0]):
        ranges.sort(key=lambda item: (item[0], item[1]))
        open_ranges: list[tuple[int, int, SpanInfo]] = []
        for start, stop, span in ranges:
            open_ranges = [held for held in open_ranges if held[1] > start]
            for _start, _stop, other in open_ranges:
                older, newer = sorted((other, span), key=lambda s: (s.timestamp, s.key))
                pair = (product, older.key, newer.key)
                if other.key != span.key and pair not in seen:
                    seen.add(pair)
                    pairs.append((older, newer))
            open_ranges.append((start, stop, span))
    return pairs


def _dedupe_active_spans(
    chunks: list[SpanInfo],
    run_started_at_by_id: dict[tuple[str, str], float] | None = None,
) -> list[SpanInfo]:
    """Drop duplicate active spans that cover the same slice during force-reingest in-flight.

    During the brief window when a force-reingest run has emitted its new
    span (``status="active"``) but has not yet emitted
    ``replacement_committed`` for the prior span, both spans appear active.
    To avoid showing double coverage in the read models, this helper keeps
    the span whose owning run has the highest ``started_at`` per
    ``(product, group, time_min, time_max)`` key and drops the others.
    The most recently started run wins, matching the temporal semantics of
    force-reingest replacement.

    ``run_started_at_by_id`` is a ``(product, run_id) -> started_at`` lookup
    supplied by the caller. When absent (or when a run_id is missing from the
    map), ``started_at`` defaults to ``0.0``. Ties on ``started_at`` fall back
    to ``run_id`` lexicographic ordering for determinism — never for temporal
    correctness.

    Non-span chunks and spans whose status is not ``"active"`` pass through
    unchanged.  Active spans missing any of ``group``/``time_min``/
    ``time_max`` in their meta also pass through (they cannot be grouped
    into a slice key).
    """
    lookup = run_started_at_by_id or {}
    winners: dict[tuple[str, Any, Any, Any], tuple[float, str]] = {}
    for chunk in chunks:
        if chunk.chunk_type != "span" or chunk.status != "active":
            continue
        meta = chunk.meta or {}
        key = _slice_dedupe_key(chunk.product, meta, chunk.slot_ranges)
        if key is None:
            continue
        run_id = str(meta.get("run_id", ""))
        started_at = float(lookup.get((chunk.product, run_id), 0.0))
        candidate = (started_at, run_id)
        current = winners.get(key)
        if current is None or current < candidate:
            winners[key] = candidate

    deduped: list[SpanInfo] = []
    for chunk in chunks:
        if chunk.chunk_type != "span" or chunk.status != "active":
            deduped.append(chunk)
            continue
        meta = chunk.meta or {}
        key = _slice_dedupe_key(chunk.product, meta, chunk.slot_ranges)
        if key is None:
            deduped.append(chunk)
            continue
        run_id = str(meta.get("run_id", ""))
        started_at = float(lookup.get((chunk.product, run_id), 0.0))
        if winners.get(key) == (started_at, run_id):
            deduped.append(chunk)
    return deduped


class JournaledRunsUnreadableError(ControlPlaneCorruptionError):
    """Runs a journal question must judge cannot be read, so it gives no answer.

    Attributes:
        runs: `(run_id, why)` for each such run, sorted.
    """

    def __init__(self, message: object, *, runs: Iterable[tuple[str, str]]) -> None:
        self.runs = tuple(sorted(runs))
        super().__init__(message)

    def __reduce__(self) -> tuple[Any, ...]:
        fields = {"runs": self.runs}
        return (_restore_with_fields, (type(self), self.args[0], fields), self.__dict__)


class RunJournalUnreadableError(ControlPlaneCorruptionError):
    """A run journal a question must read does not parse or holds malformed entries.

    Attributes:
        run_id: The run whose journal cannot be read.
    """

    def __init__(self, message: object, *, run_id: str) -> None:
        self.run_id = run_id
        super().__init__(message)

    def __reduce__(self) -> tuple[Any, ...]:
        fields = {"run_id": self.run_id}
        return (_restore_with_fields, (type(self), self.args[0], fields), self.__dict__)


def _unreleased(missing: str) -> ValueError:
    """Return the parse error for a journal without `missing`, which an unreleased version wrote."""
    return ValueError(f"it holds no {missing}, so an unreleased version of Firecube wrote it")


def _journal_object(data: bytes) -> dict[str, Any]:
    """Parse the bytes of a run journal and check the schema version of its envelope.

    Raises:
        ValueError: The bytes are no JSON, or the schema version is absent or not this one.
        TypeError: The JSON is not an object.
    """
    content = json.loads(data)
    if not isinstance(content, dict):
        raise TypeError("the journal is not a JSON object")
    version = content.get("schema_version")
    if version is None:
        raise _unreleased("schema_version")
    if version != RUN_JOURNAL_SCHEMA_VERSION:
        raise ValueError(f"its schema version {version!r} is not {RUN_JOURNAL_SCHEMA_VERSION!r}")
    return content


def _key_digests(items: Any) -> list[tuple[str, str, str]]:
    """Parse journaled `{"node_path", "key", "digest"}` entries into triples, in order.

    Raises:
        ValueError: An entry holds no digest, so an unreleased version wrote it.
        KeyError: An entry lacks a node path or key.
        TypeError: An entry is no object, or a part is not a string.
    """
    keys: list[tuple[str, str, str]] = []
    for item in items:
        if isinstance(item, dict) and "digest" not in item:
            raise _unreleased("digest")
        keys.append((item["node_path"], item["key"], item["digest"]))
    if not all(isinstance(part, str) for key in keys for part in key):
        raise TypeError("changed_keys holds a node path, key or digest that is not a string")
    return keys


def _revision_writes(run_id: str, data: bytes) -> list[tuple[str, str, str]]:
    """Return the `(node_path, key, digest)` triples a revision journal records, in order.

    Raises:
        RunJournalUnreadableError: The journal or its `changed_keys` cannot be read.
    """
    try:
        return _key_digests(_journal_object(data)["changed_keys"])
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RunJournalUnreadableError(
            f"the journal of run {run_id} cannot be read: {exc}", run_id=run_id
        ) from exc


def _restore_writes(run_id: str, data: bytes) -> dict[tuple[str, str], str]:
    """Return `(node_path, key)` to the digest a restore journal records; a later entry wins.

    Raises:
        RunJournalUnreadableError: The journal or its `rewritten_keys` cannot be read.
    """
    try:
        items = _journal_object(data)["rewritten_keys"]
        if not isinstance(items, list):
            raise TypeError("rewritten_keys is not a list")
        return {(node_path, key): digest for node_path, key, digest in _key_digests(items)}
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RunJournalUnreadableError(
            f"the journal of restore run {run_id} cannot be read: {exc}", run_id=run_id
        ) from exc


def _json_repr(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _group_axis_summary(group_payload: Any) -> dict[str, Any]:
    if not isinstance(group_payload, dict):
        return {"kind": None, "size": None, "params": group_payload}
    return {
        "kind": group_payload.get("kind"),
        "size": group_payload.get("size"),
        "params": group_payload.get("params", {}),
    }


def _format_resolved_index_diff(stored: dict[str, Any], incoming: dict[str, Any]) -> str:
    """Format a field-level diff between two resolved-index payloads."""

    lines = ["resolved index field diff:"]

    for field in ("schema_version", "name"):
        stored_value = stored.get(field)
        incoming_value = incoming.get(field)
        if stored_value != incoming_value:
            lines.append(
                f"- {field}: stored={_json_repr(stored_value)} "
                f"incoming={_json_repr(incoming_value)}"
            )

    stored_groups_raw = stored.get("groups", {})
    incoming_groups_raw = incoming.get("groups", {})
    stored_groups = stored_groups_raw if isinstance(stored_groups_raw, dict) else {}
    incoming_groups = incoming_groups_raw if isinstance(incoming_groups_raw, dict) else {}
    stored_group_names = set(stored_groups)
    incoming_group_names = set(incoming_groups)
    only_stored = sorted(stored_group_names - incoming_group_names)
    only_incoming = sorted(incoming_group_names - stored_group_names)
    if only_stored:
        lines.append(f"- groups.only_in_stored={_json_repr(only_stored)}")
    if only_incoming:
        lines.append(f"- groups.only_in_incoming={_json_repr(only_incoming)}")

    for group in sorted(stored_group_names & incoming_group_names):
        stored_axis = _group_axis_summary(stored_groups[group])
        incoming_axis = _group_axis_summary(incoming_groups[group])
        for field in ("kind", "size", "params"):
            stored_value = stored_axis.get(field)
            incoming_value = incoming_axis.get(field)
            if stored_value != incoming_value:
                lines.append(
                    f"- group {group!r}.{field}: stored={_json_repr(stored_value)} "
                    f"incoming={_json_repr(incoming_value)}"
                )

    stored_hash = hashlib.sha256(canonical_index_bytes(stored)).hexdigest()[:16]
    incoming_hash = hashlib.sha256(canonical_index_bytes(incoming)).hexdigest()[:16]
    lines.append(f"stored_hash={stored_hash}")
    lines.append(f"incoming_hash={incoming_hash}")
    return "\n".join(lines)


@dataclass(frozen=True, slots=True)
class BlockingRuns:
    """The runs that refuse a maintenance admission, as `ChunkManager.blocking_runs` found them.

    Attributes:
        runs: Each blocking run, oldest run id first.
        unreadable: `(run_id, error)` for each run or attempt marker storage could not read.
        tombstoned: The run ids whose every attempt marker is a tombstone.
        marked: True when the attempt markers answered; False when the run scan did.
    """

    runs: tuple[RunInfo, ...]
    unreadable: tuple[tuple[str, str], ...]
    tombstoned: frozenset[str] = frozenset()
    marked: bool = False


@dataclass(slots=True)
class _AdmissionAttempt:
    """One create of the admission record: the incarnation it writes, and its watchdog.

    Attributes:
        incarnation: The incarnation this create writes into the record, chosen before it.
        deadline_s: The watchdog's delay, `RUN_ADMISSION_LEAK_DEADLINE_S` when it was armed.
        returned_at: Monotonic time when `acquire_claim` returned the handle, or None.
        refused: True when the create was refused, so it wrote no record.
        expired: True once the watchdog fired, also when it found no record or handle yet.
        refusal_raised: True once the start was refused for the expiry.
        timer: The watchdog, armed before the create.
    """

    incarnation: str
    deadline_s: float
    returned_at: float | None = None
    refused: bool = False
    expired: bool = False
    refusal_raised: bool = False
    timer: threading.Timer | None = None

    def cancel(self) -> None:
        """Stop the watchdog; no record of this create is left to end."""
        if self.timer is not None:
            self.timer.cancel()


class _AdmissionLatch(ClaimLossLatch):
    """Hands the admission handle to its scope while the handle is built, before its heartbeat.

    It reports a claim loss to the run's own latch too, when the start has one.
    """

    def __init__(self, admission: RunAdmission, outer: ClaimLossLatch | None) -> None:
        super().__init__()
        self._admission = admission
        self._outer = outer

    def track(self, handle: ClaimHandle) -> None:
        """Store `handle` on the scope first, so its cleanup can reach it.

        A handle whose create outlived the watchdog deadline is released here, before its
        heartbeat starts; the start is then refused.
        """
        admission = self._admission
        with admission._expiry_lock:
            admission.handle = handle
            attempt = admission._attempt
            expired = attempt is not None and attempt.expired
        super().track(handle)
        if self._outer is not None:
            self._outer.track(handle)
        if expired:
            admission._release_late(handle)

    def set(self, domain: str) -> None:
        """Record the loss here and in the run's latch."""
        super().set(domain)
        if self._outer is not None:
            self._outer.set(domain)


class RunAdmission:
    """One start's hold of the product's run admission claim, `<product>:run_admission:all`.

    Use it as a context manager. In the block, call `acquire`, compare the peers, record the
    start, then call `started`. In ordinary cleanup, leaving the block releases the claim and
    logs the hold time as `admission_hold_s`. An interrupt that stops the release gets one
    more release before it propagates. After `started`, a failed release, an error or an
    interrupt in the block records the run failed with no ledger number.

    An interrupt that arrives as the block exits, before the cleanup begins, skips both the
    release and `record_failed`. The watchdog below then retires the claim at its deadline.

    A watchdog bounds every hold. A daemon timer of `RUN_ADMISSION_LEAK_DEADLINE_S`, read when
    it is armed, starts before each create of the record; the release cancels it. When it
    fires, it releases this start's handle, or retires a record this create left without one.
    A start that still holds the claim then fails at its release, before any payload write.
    A create that outlives the deadline is refused: its handle is released as it registers,
    before its heartbeat starts.

    The hold runs on the monotonic clock, from the return of `ChunkManager.acquire_claim` to
    the end of the handle's release. A wait inside the create is not part of it. A create
    whose handle never returned logs no hold.

    Each create chooses its incarnation before it starts and writes it into the record. A
    record left without a handle is this create's only while it holds this start's owner id
    and that incarnation. The release and the watchdog retire no other record.

    Attributes:
        handle: The claim handle, stored while the claim service builds it, before its
            heartbeat starts.
    """

    def __init__(
        self,
        manager: ChunkManager,
        *,
        product: str,
        owner_id: str,
        latch: ClaimLossLatch | None = None,
    ) -> None:
        self._manager = manager
        self._product = product
        self._owner_id = owner_id
        self._domain = run_admission_domain(product)
        self.handle: ClaimHandle | None = None
        self._latch = _AdmissionLatch(self, latch)
        self._attempt: _AdmissionAttempt | None = None
        # Orders the watchdog's expiry against a late handle's registration.
        self._expiry_lock = threading.Lock()
        self._record_failed: Callable[[str], None] | None = None

    def __enter__(self) -> RunAdmission:
        return self

    def acquire(self) -> None:
        """Take the claim; while another start holds it, read it once per retry.

        Each retry follows a jittered backoff and continues while the claim changes hands. It
        ends when the claim is stale, or when one holder (owner and incarnation) has kept it
        longer than `RUN_ADMISSION_HOLDER_LIMIT_S`.

        Raises:
            ClaimConflictError: The retry ended; the message names the holder and the clear
                command.
        """
        manager, domain = self._manager, self._domain
        backoff = _RUN_ADMISSION_FIRST_BACKOFF_S
        holder: tuple[str, str | None] | None = None
        held_since = 0.0
        while True:
            attempt = self._arm()
            try:
                with reporting_claim_loss(self._latch):
                    handle = manager.acquire_claim(
                        product=self._product,
                        domain=domain,
                        owner_id=self._owner_id,
                        describe_conflict=False,
                        incarnation=attempt.incarnation,
                    )
                    attempt.returned_at = time.monotonic()
            except FirecubeError as exc:
                # A refused create writes no record: a conflict, or a label or layout refusal.
                attempt.refused = True
                attempt.cancel()
                if not isinstance(exc, ClaimConflictError):
                    raise
                conflict = exc
            else:
                self.handle = handle
                if attempt.expired:
                    # The create outlived its deadline; its handle was released as it registered.
                    attempt.refusal_raised = True
                    raise self._expiry_refusal(attempt)
                return
            # Poll the held claim until it is free; the next acquire may meet another holder.
            while True:
                time.sleep(backoff * (0.5 + random.random()))
                backoff = min(backoff * 2, _RUN_ADMISSION_MAX_BACKOFF_S)
                claim = manager.find_claim(product=self._product, domain_id=domain.identifier)
                if claim is None:
                    break
                now = time.monotonic()
                if (claim.owner_id, claim.incarnation) != holder:
                    holder, held_since = (claim.owner_id, claim.incarnation), now
                # A stale holder stopped its heartbeat and cannot release the claim.
                if claim.stale or now - held_since > RUN_ADMISSION_HOLDER_LIMIT_S:
                    raise manager._described_conflict(
                        product=self._product, domain=domain, conflict=conflict
                    ) from conflict

    def started(self, record_failed: Callable[[str], None]) -> None:
        """Note that the start record is durable; `record_failed(error)` ends the run failed."""
        self._record_failed = record_failed

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        try:
            self._release()
        except BaseException as error:
            if not isinstance(error, Exception):
                # An interrupt stopped the release: release once more before it propagates.
                try:
                    self._release()
                except Exception as again:
                    self._warn_held(again)
            self._fail_start(exc or error)
            if exc is None or not isinstance(error, Exception):
                raise
            self._warn_held(error)
            return False
        if exc is not None:
            self._fail_start(exc)
        return False

    def _arm(self) -> _AdmissionAttempt:
        """Arm the watchdog of the next create, before that create can write a record."""
        attempt = _AdmissionAttempt(
            incarnation=uuid.uuid4().hex, deadline_s=float(RUN_ADMISSION_LEAK_DEADLINE_S)
        )
        timer = threading.Timer(attempt.deadline_s, self._expire, args=(attempt,))
        timer.daemon = True
        timer.name = f"firecube-admission-watchdog-{self._owner_id}"
        attempt.timer = timer
        self._attempt = attempt
        timer.start()
        return attempt

    def _expire(self, attempt: _AdmissionAttempt) -> None:
        """End a hold that outlived its deadline; the start then fails at its release.

        It marks the create expired first, also when no record or handle exists yet, so a
        handle that registers later is released as it registers. Then it releases this start's
        handle, which stops its heartbeat, or retires a record the create left without a
        handle. It never raises.
        """
        try:
            with self._expiry_lock:
                if attempt is not self._attempt or attempt.refused:
                    return  # a later create replaced this one, or this one wrote nothing
                handle = self.handle
                if handle is not None and handle.released:
                    return
                attempt.expired = True
            if handle is not None:
                handle.release()
                self._manager.log.warning(
                    "The run admission claim of %s was held longer than %s s; its watchdog "
                    "released it, and the start fails at its release.",
                    self._owner_id,
                    attempt.deadline_s,
                )
            elif not attempt.refused and not self._retire_unreturned(attempt):
                self._warn_held(RuntimeError("its record kept changing while it was retired"))
        except Exception as exc:
            self._warn_held(exc)

    def _release(self) -> None:
        """Release the claim this start holds, also a record its create left without a handle.

        Raises:
            ClaimReleaseError: A heartbeat write was still in flight; the claim stays held.
            ClaimLostError: Another writer changed the claim record while this start held it,
                or the watchdog released it after its deadline.
        """
        handle, attempt = self.handle, self._attempt
        if handle is None:
            # A refused create wrote nothing; any other end of a create may have.
            if attempt is not None and not attempt.refused and self._retire_unreturned(attempt):
                attempt.cancel()
            return
        if not handle.released:
            handle.release()
            if attempt is not None and attempt.returned_at is not None:
                hold_s = max(time.monotonic() - attempt.returned_at, 0.0)
                self._manager.log.info(
                    "run admission: admission_hold_s=%.4f owner=%s product=%s",
                    hold_s,
                    self._owner_id,
                    self._product,
                    extra={"admission_hold_s": hold_s},
                )
        if attempt is None:
            return
        attempt.cancel()
        if attempt.expired:
            if not attempt.refusal_raised:
                attempt.refusal_raised = True
                raise self._expiry_refusal(attempt)
            return
        if handle.lost:
            raise ClaimLostError(
                Message(
                    "Claim {claim_domain} was taken over by another writer while run "
                    "{claim_owner} compared its peers and recorded its start.",
                    claim_domain=handle.info.domain,
                    claim_owner=self._owner_id,
                    product=self._product,
                ),
                domain=handle.info.domain,
            )

    def _release_late(self, handle: ClaimHandle) -> None:
        """Release a handle whose create outlived the deadline, as it registers; never raise.

        `release` sets the heartbeat's stop event first, so the heartbeat it is about to start
        ends at once, also when the retire of the record fails.
        """
        try:
            handle.release()
        except Exception as exc:
            self._warn_held(exc)
        else:
            self._manager.log.warning(
                "The run admission claim of %s was taken after its watchdog deadline; it was "
                "released at once, and the start is refused.",
                self._owner_id,
            )

    def _expiry_refusal(self, attempt: _AdmissionAttempt) -> ClaimLostError:
        """Return the refusal of a start whose claim outlived its watchdog deadline."""
        return ClaimLostError(
            Message(
                "Claim {claim_domain} of run {claim_owner} outlived its watchdog deadline of "
                "{deadline_s} s, so the watchdog ended it and this start is refused.",
                claim_domain=self._domain.identifier,
                claim_owner=self._owner_id,
                deadline_s=attempt.deadline_s,
                product=self._product,
            ),
            domain=self._domain.identifier,
        )

    def _retire_unreturned(self, attempt: _AdmissionAttempt) -> bool:
        """Retire the record `attempt` wrote without a handle; True when no such record is left.

        Such a record has no heartbeat. It is this create's when it holds this start's owner id
        and the create's incarnation. A retire that a change raced is tried again.
        """
        manager = self._manager
        for _ in range(_RUN_ADMISSION_RETIRE_TRIES):
            claim = manager.find_claim(product=self._product, domain_id=self._domain.identifier)
            if claim is None or not self._written_by(claim, attempt):
                return True
            service = manager.repo.claims
            if service is None:
                return False
            outcome = service.release_claim_if_unchanged(product=self._product, claim=claim)
            if outcome != "changed":
                return True
        return False

    def _written_by(self, claim: ClaimInfo, attempt: _AdmissionAttempt) -> bool:
        """Whether `claim` is the record `attempt` created: this owner and its incarnation."""
        return claim.owner_id == self._owner_id and claim.incarnation == attempt.incarnation

    def _fail_start(self, error: BaseException) -> None:
        """Record the run failed once, when its start record is durable; never raise."""
        record_failed, self._record_failed = self._record_failed, None
        if record_failed is None:
            return
        try:
            record_failed(str(error) or type(error).__name__)
        except Exception as exc:
            self._manager.log.warning("Run %s was not recorded failed: %s", self._owner_id, exc)

    def _warn_held(self, error: BaseException) -> None:
        self._manager.log.warning(
            "The run admission claim of %s was not released: %s", self._owner_id, error
        )


class ChunkManager:
    """Facade over the control plane of one product's chunk state."""

    __slots__ = (
        "_filesystem",
        "_owned_workspace",
        "_workspace",
        "deletion_engine",
        "log",
        "product_name",
        "repo",
    )

    def __init__(
        self,
        binding: StorageBinding,
        workspace: Path | None = None,
        *,
        filesystem: StorageFilesystem | None = None,
        time_dim_name: str = "timestamp",
    ) -> None:
        self._workspace = workspace
        self._owned_workspace: Path | None = None
        self._filesystem = filesystem
        self.repo = ManifestRepository(
            binding=binding,
            workspace=workspace,
            filesystem=filesystem,
        )
        self.log = logging.getLogger(f"{__name__}.ChunkManager")
        self.deletion_engine = DeletionEngine(
            self, filesystem=filesystem, time_dim_name=time_dim_name
        )

    @property
    def workspace(self) -> Path:
        """The workspace directory.

        Without a `workspace` argument, the first read creates a temporary directory that
        `close` removes. The manager never creates one before that read.
        """
        if self._workspace is None:
            import tempfile

            self._owned_workspace = Path(tempfile.mkdtemp(prefix="firecube_chunks_"))
            self._workspace = self._owned_workspace
        return self._workspace

    @property
    def base_uri(self) -> str:
        """Current base URI for product storage."""
        return self.repo.base_uri

    @property
    def storage_config(self) -> Any | None:
        """Current storage configuration (e.g. S3 credentials)."""
        return self.repo.storage_config

    def get_product_root(self, product: str) -> str:
        """Return the resolved product root URI."""
        return self.repo.get_product_root_uri(product)

    def get_control_root(self, product: str) -> str:
        """Return the resolved .firecube/ control root URI."""
        return self.repo.get_control_root_uri(product)

    def close(self) -> None:
        """Close the repository, flushing writers, and remove a temporary workspace it created."""
        if hasattr(self, "repo"):
            self.repo.close()
        owned, self._owned_workspace = getattr(self, "_owned_workspace", None), None
        if owned is not None:
            shutil.rmtree(owned, ignore_errors=True)
            self._workspace = None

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
        """Record the start of a new run, then check the product's exclusive maintenance claim.

        Raises:
            ValueError: `run_id` is empty, has an empty or traversal segment, or has a
                segment named `run.json`; nothing is written.
            ProductUnderMaintenanceError: Another owner holds that claim, or it cannot be
                read. The run is recorded failed with the refusal text before the raise.
            ProductLabelMismatchError: The store records another product label; no run
                is recorded.
        """
        _validate_run_id(run_id)
        self.repo.record_run_started(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=size,
            meta=meta,
            slot_range=slot_range,
            slot_group=slot_group,
        )
        try:
            self.check_exclusive_maintenance(product=product, owner_id=run_id)
        except ProductUnderMaintenanceError as exc:
            self._record_refused_start(
                product=product,
                run_id=run_id,
                output_path=output_path,
                output_format=output_format,
                size=size,
                meta=meta,
                slot_range=slot_range,
                slot_group=slot_group,
                error=str(exc),
            )
            raise

    def _record_refused_start(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        error: str,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> None:
        """Record a run that the exclusive maintenance claim refused as failed; log a failure.

        The run wrote no payload, so in the ledger layout it takes no number: its `run.json`
        records the failure and its marker goes.
        """
        try:
            self.repo._wal_writer.record_run_terminal(
                product=product,
                run_id=run_id,
                output_path=output_path,
                output_format=output_format,
                size=size,
                meta=meta,
                status="failed",
                error=error,
                slot_range=slot_range,
                slot_group=slot_group,
                numbered=False,
            )
        except Exception:
            # Log, never raise: the refusal is the error the caller must see.
            self.log.exception("Failed to record refused run %s of %s as failed", run_id, product)

    def check_exclusive_maintenance(self, *, product: str, owner_id: str) -> None:
        """Refuse a writer while another owner holds the product's exclusive maintenance claim.

        Reads the one claim file by name. An absent claim, or one that `owner_id` owns, passes.

        Raises:
            ProductUnderMaintenanceError: Another owner holds the claim, or it cannot be read.
            ProductLabelMismatchError: The store records another product label.
        """
        check_exclusive_maintenance(repo=self.repo, product=product, owner_id=owner_id)

    def require_exclusive_maintenance(self, *, product: str, owner_id: str) -> None:
        """Refuse `owner_id` unless it holds the product's exclusive maintenance claim.

        Reads the one claim file by name. An absent claim, another owner's claim and an
        unreadable claim each refuse. Call it before each write that needs the claim held.

        Raises:
            ProductUnderMaintenanceError: `owner_id` does not hold the claim, or it cannot be read.
            ProductLabelMismatchError: The store records another product label.
        """
        require_exclusive_maintenance(repo=self.repo, product=product, owner_id=owner_id)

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
        plan: EntryPlan | None = None,
        replan: Callable[[], EntryPlan] | None = None,
    ) -> None:
        """Record a terminal run state (complete/failed/abandoned), after it reads run.json again.

        In the ledger layout the attempt's ledger entry is the terminal record, then `run.json`,
        then the marker goes. Once the entry takes effect, a failed later step only warns.
        `plan` names the view a completion that depends on earlier state was planned on;
        `replan` plans it again on a newer view and returns the new plan.

        Raises:
            ReplanLimitError: Newer entries changed what the plan reads too often; nothing
                is numbered.
            RunAlreadyTerminalError: Another process ended the run; nothing is written and
                no queued event survives. `refuse_ended=False` skips this read and the refusal.
            ControlPlaneCorruptionError: run.json or one of its fields does not parse, or it is
                missing beside event segments; nothing is written.
        """
        self.repo._wal_writer.record_run_terminal(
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
            plan=plan,
            replan=replan,
        )

    def record_run_started_with_replacement(
        self,
        *,
        product: str,
        run_id: str,
        replaces: list[str],
    ) -> None:
        """Record informational replacement intent for a run, then check exclusive maintenance.

        Raises:
            ValueError: `run_id` is empty, has an empty or traversal segment, or has a
                segment named `run.json`; nothing is written.
            ProductUnderMaintenanceError: Another owner holds the product's exclusive
                maintenance claim, or it cannot be read. The run is recorded failed first.
        """
        _validate_run_id(run_id)
        self.repo.record_run_started_with_replacement(
            product=product,
            run_id=run_id,
            replaces=replaces,
        )
        try:
            self.check_exclusive_maintenance(product=product, owner_id=run_id)
        except ProductUnderMaintenanceError as exc:
            # The run started earlier; its terminal record names what abandon would name.
            entry: dict[str, Any] = {}
            with contextlib.suppress(Exception):
                entry = self.repo._get_run_entry(product=product, run_id=run_id)
            self._record_refused_start(
                product=product,
                run_id=run_id,
                output_path=str(entry.get("output_path") or entry.get("run_uri") or ""),
                output_format=str(entry.get("output_format") or "control"),
                size=classify_entry(entry).size,
                meta={"operation": "replacement"},
                error=str(exc),
            )
            raise

    def record_replacement_committed(
        self,
        *,
        product: str,
        run_id: str,
        replacing_run_id: str,
        replaced_span_keys: list[str],
    ) -> None:
        """Record terminal replacement commit for prior spans."""
        self.repo.record_replacement_committed(
            product=product,
            run_id=run_id,
            replacing_run_id=replacing_run_id,
            replaced_span_keys=replaced_span_keys,
        )

    def record_prior_span_changes(
        self,
        *,
        product: str,
        run_id: str,
        changes: Sequence[tuple[Mapping[str, Any], Sequence[Sequence[int]]]],
        replacement_timestamp: float,
    ) -> None:
        """Record in run `run_id` the slots each earlier span keeps after the run writes over it.

        Each change is `(record, left)`; no slot left records the span replaced. The change
        takes effect with the run's entry and outlives the span that wrote over the slots.
        """
        self.repo._wal_writer.record_prior_span_changes(
            product=product,
            run_id=run_id,
            changes=changes,
            replacement_timestamp=replacement_timestamp,
        )

    def record_maintenance_started(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
    ) -> None:
        """Record the start of a maintenance run (delete/scrub/archive_restore)."""
        self.repo.record_maintenance_started(
            product=product,
            run_id=run_id,
            op=op,
            scope_meta=scope_meta,
        )

    def record_maintenance_completed(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
    ) -> None:
        """Record terminal completion of a maintenance run, after it reads run.json again.

        Raises:
            RunAlreadyTerminalError: run.json is terminal already; nothing is written.
            ControlPlaneCorruptionError: run.json or one of its fields does not parse, or it is
                missing beside event segments; nothing is written.
        """
        self.repo.record_maintenance_completed(
            product=product,
            run_id=run_id,
            op=op,
            scope_meta=scope_meta,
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
        """Record terminal failure of a maintenance run, after it reads run.json again.

        Raises:
            RunAlreadyTerminalError: run.json is terminal already; nothing is written.
            ControlPlaneCorruptionError: run.json or one of its fields does not parse, or it is
                missing beside event segments; nothing is written.
        """
        self.repo.record_maintenance_failed(
            product=product,
            run_id=run_id,
            op=op,
            scope_meta=scope_meta,
            error=error,
        )

    def record_run_failed(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        error: str,
        refuse_ended: bool = True,
        numbered: bool = True,
    ) -> None:
        """Record a failed run; it raises what `record_run_terminal` raises.

        `numbered` False ends the attempt without a ledger number: for a store not yet a ledger,
        or for a run refused before its first payload write.
        """
        self.repo._wal_writer.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=size,
            meta=meta,
            status="failed",
            error=error,
            refuse_ended=refuse_ended,
            numbered=numbered,
        )

    def record_span(
        self,
        product: str,
        run_id: str,
        batch_id: str,
        group: str,
        status: str,
        reason: str | None = None,
        coverage: SpanCoverage | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        """Record a span event (chunk write or state change) within a run."""
        self.repo.record_span_event(
            product=product,
            run_id=run_id,
            batch_id=batch_id,
            group=group,
            status=status,
            reason=reason,
            coverage=coverage,
            meta=meta,
        )

    def record_schema_verification(
        self,
        product: str,
        run_id: str,
        group: str,
        plugin: str,
        schema_hash: str,
        verified_at: str,
        expected_time_count: int,
        meta: dict[str, Any] | None = None,
    ) -> None:
        """Record a schema verification audit event for observability.

        Audit records are NOT consulted for skip logic. Each pod writes its own
        record (verified_at differs).
        """
        self.repo.record_schema_verification_event(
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
        """Record an ``index_ensured`` audit event summarising the resolved index.

        Fired once at DirectZarr pod startup and once per ``firecube zarr index
        rebuild`` invocation. The payload carries only ``identity_hash``,
        ``axis_kinds``, ``groups`` and ``outcome`` — never the full resolved
        payload — so operators can correlate WAL entries with telemetry without
        duplicating the on-disk record.
        """
        self.repo.record_index_ensured_event(event)

    def record_time_coord_consolidation(
        self,
        groups: tuple[str, ...],
        timestamp_iso: str,
    ) -> None:
        """Record that time coordinate consolidation has sealed these groups."""

        event = ConsolidatedTimeCoord(
            run_id=TIME_COORD_CONSOLIDATION_RUN_ID,
            timestamp_iso=timestamp_iso,
            groups=groups,
        )
        self.repo.record_time_coord_consolidation(event)

    def list_time_coord_consolidations(self, *, product: str) -> list[ConsolidatedTimeCoord]:
        """Return WAL events that sealed time coordinates for a product."""

        return self.repo.list_time_coord_consolidations(product=product)

    def discover_manifests(self) -> list[str]:
        """Scan the workspace for products with control-plane roots."""
        return self.repo.discover_manifests()

    def discover_products(self) -> list[tuple[StorageUri, str | None]]:
        """Return the URI and recorded label of each product with a `.firecube/` under the base URI.

        A product that records no label pairs with `None`. Writes nothing.

        Raises:
            ManifestError: A product's stamp, run record or claim record cannot be read.
            ProductLabelConflictError: An unstamped product's records name several labels.
        """
        products: list[tuple[StorageUri, str | None]] = []
        for control_uri in self.repo.discover_manifests():
            root = StorageUri.parse(control_uri).parent()
            fs = cast(StorageFilesystemFull, self.repo._fs)
            products.append((root, recorded_product_label(fs, root)))
        return products

    def parse_manifest(self, manifest_uri: str) -> Generator[SpanInfo, None, None]:
        """Yield SpanInfo records from a manifest URI."""
        return self.repo.parse_manifest(manifest_uri)

    def _build_run_started_at_lookup(self, chunks: list[SpanInfo]) -> dict[tuple[str, str], float]:
        """Return ``(product, run_id) -> started_at`` for the runs of colliding active spans.

        Only the runs whose active spans share a slice with another active span are read,
        each by its record. A run that is not recorded gets no entry, as `list_runs` gives
        it none. Callers outside the dedupe path should not use this helper.

        Emits a ``DEBUG`` log line on every invocation so operators (and
        tests) can observe the run-started lookup miss on the ``list_spans``
        hot path without patching the method itself. Line count == number of
        lookups the dedupe path builds.
        """
        by_slice: dict[tuple[Any, ...], set[tuple[str, str]]] = {}
        for chunk in chunks:
            if chunk.chunk_type != "span" or chunk.status != "active":
                continue
            meta = chunk.meta or {}
            key = _slice_dedupe_key(chunk.product, meta, chunk.slot_ranges)
            if key is not None:
                by_slice.setdefault(key, set()).add((chunk.product, str(meta.get("run_id", ""))))
        colliding = sorted({run for runs in by_slice.values() if len(runs) > 1 for run in runs})
        log.debug(
            "run-started cache miss: reading WAL for run_started_at lookup across %d product(s) with active-span slice collision",
            len({product for product, _ in colliding}),
        )
        lookup: dict[tuple[str, str], float] = {}
        for prod, run_id in colliding:
            try:
                started_at = self.repo.run_started_at(product=prod, run_id=run_id)
            except ControlPlaneCorruptionError:
                # The record cannot be read alone: take every run as the listing gives it.
                return {
                    (product, run.run_id): run.started_at
                    for product in sorted({product for product, _ in colliding})
                    for run in self.list_runs(product=product)
                }
            if started_at is not None:  # a run that is not recorded is not listed either
                lookup[(prod, run_id)] = started_at
        return lookup

    def list_spans(
        self,
        *,
        product: str,
        group: str | None = None,
        plugin: str | None = None,
        run_id: str | None = None,
        time_overlaps: tuple[str, str] | None = None,
        time_min_after: str | None = None,
        time_max_before: str | None = None,
        include_replaced: bool = False,
        pattern: str | None = None,
        before: datetime | None = None,
        after: datetime | None = None,
        chunk_type: str | None = None,
        status: str | None = None,
        meta: dict[str, Any] | None = None,
        filter_fn: Callable[[SpanInfo], bool] | None = None,
        refuse_unparseable: bool = False,
    ) -> tuple[SpanInfo, ...]:
        """Return the product's records that every filter admits, newest first.

        `group`, `plugin` and `run_id` each require that value in the record's meta, as
        `meta` does. By default a time filter leaves out spans whose bounds do not parse.

        A force-reingest run and the run it replaces both hold an active span until
        `replacement_committed` lands. Of the active spans that share
        `(product, group, time_min, time_max)`, only the span of the latest-started run is
        returned. Other records pass through unchanged.

        The replacement recorder in `firecube.ingestor.runtime.recording` reads
        `self.repo.list_chunks(...)` to see every active span; its call site marks that bypass.

        Raises:
            UnparseableSpanBoundsError: `refuse_unparseable` is set and a time filter meets
                span bounds that do not parse.
        """
        wanted = _wanted_meta(meta, group=group, plugin=plugin, run_id=run_id)
        if wanted is None:
            return ()
        chunks = self.repo.list_chunks(
            pattern=pattern,
            product=product,
            before=before,
            after=after,
            chunk_type=chunk_type,
            status=status,
            include_replaced=include_replaced,
            meta=wanted or None,
            time_min_after=time_min_after,
            time_max_before=time_max_before,
            time_overlaps=time_overlaps,
            filter_fn=filter_fn,
            refuse_unparseable=refuse_unparseable,
        )
        return self._deduped(chunks)

    def list_spans_with_duplicates(
        self,
        *,
        product: str,
        group: str | None = None,
        plugin: str | None = None,
        time_overlaps: tuple[str, str] | None = None,
        include_replaced: bool = False,
        pattern: str | None = None,
        before: datetime | None = None,
        after: datetime | None = None,
        chunk_type: str | None = None,
        meta: dict[str, Any] | None = None,
        refuse_unparseable: bool = False,
    ) -> tuple[tuple[SpanInfo, ...], tuple[tuple[SpanInfo, SpanInfo], ...]]:
        """Return `list_spans` of these filters and the duplicate active spans, from one read.

        The duplicates are found among the spans every filter but `pattern` admits, before
        one span of a slice is left out.
        """
        wanted = _wanted_meta(meta, group=group, plugin=plugin)
        if wanted is None:
            return (), ()
        swept: list[SpanInfo] = []
        chunks = self.repo._projection.list_chunks(
            pattern=pattern,
            product=product,
            before=before,
            after=after,
            chunk_type=chunk_type,
            include_replaced=include_replaced,
            meta=wanted or None,
            time_overlaps=time_overlaps,
            refuse_unparseable=refuse_unparseable,
            before_pattern=swept,
        )
        return self._deduped(chunks), tuple(_overlapping_active_spans(swept))

    def _deduped(self, chunks: list[SpanInfo]) -> tuple[SpanInfo, ...]:
        """Return `chunks` with one active span kept of each slice, the latest-started run's."""
        run_started_at_by_id = (
            self._build_run_started_at_lookup(chunks)
            if _has_active_span_slice_collision(chunks)
            else None
        )
        return tuple(_dedupe_active_spans(chunks, run_started_at_by_id=run_started_at_by_id))

    def has_active_spans(self, *, product: str, plugin: str | None = None) -> bool:
        """Tell whether the product holds an active span, of `plugin` when it is given.

        On a ledger store the checkpoint's counts answer while no later entry can change
        them; otherwise the spans are listed.
        """
        with self.repo.read_scope():
            if plugin != "":
                summary = self.repo.checkpoint_summary(product, Scope(spans_only=True))
                if summary is not None and not summary.needed:
                    counts = summary.manifest
                    found = counts.active_spans if plugin is None else counts.plugins.get(plugin, 0)
                    return found > 0
            return bool(self.list_spans(product=product, chunk_type="span", plugin=plugin))

    def failed_runs_may_hold_spans(self, *, product: str) -> bool:
        """Tell whether a failed run may have left spans; False means that none did.

        On a ledger store the checkpoint counts the entries that may leave a failed run with
        spans, its own or another attempt's, and the tail entries are read. Any other store, or
        a checkpoint that cannot tell, answers True, so the caller reads the history.
        """
        summary = self.repo.checkpoint_summary(product, Scope(spans_only=True), failed=True)
        if summary is None or summary.manifest.failed is None:
            return True
        return summary.failed or summary.manifest.failed > 0

    def spans_overlapping(
        self, *, product: str, group: str, start: int, end: int
    ) -> tuple[SpanInfo, ...]:
        """Return the active spans of `group` that store a slot in `[start, end)`, newest first.

        An empty or inverted range overlaps no span.
        """
        if end <= start:
            return ()
        chunks = self.repo.list_chunks(
            product=product, chunk_type="span", meta={"group": group}, touching=(group, start, end)
        )
        lookup = (
            self._build_run_started_at_lookup(chunks)
            if _has_active_span_slice_collision(chunks)
            else None
        )
        return tuple(
            span
            for span in _dedupe_active_spans(chunks, run_started_at_by_id=lookup)
            if any(first < end and stop > start for first, stop in span.slot_ranges)
        )

    def spans_of_run(self, *, product: str, run_id: str) -> tuple[SpanInfo, ...]:
        """Return every active span that run `run_id` recorded, newest first.

        No span is dropped because another run's span covers the same slice.
        """
        return tuple(
            self.repo.list_chunks(product=product, chunk_type="span", meta={"run_id": run_id})
        )

    def slot_coverage(
        self,
        *,
        product: str,
        group: str | None = None,
        slot_range: tuple[int, int] | None = None,
    ) -> dict[str, tuple[tuple[int, int], ...]]:
        """Return, per group, the merged half-open slot ranges that active spans store.

        With `group`, only that group is reported. A group without a span is absent. On a
        ledger store the checkpoint's cover answers while no later entry can change it.

        `slot_range`, half-open and used with `group`, limits the answer to the slots in it, and
        the store reads only the spans that meet it. A store with no usable checkpoint has
        no block to read by range, so it answers as it does without a range: the history is
        read whole, and a damaged run record in it is refused.
        """
        ranged = slot_range is not None and group is not None
        if ranged:
            assert slot_range is not None and group is not None
            with self.repo.read_scope():
                summary = self.repo.checkpoint_summary(product, Scope(group=group, spans_only=True))
                ranged = summary is not None
                if summary is not None and summary.needed:
                    slots = Scope(
                        touching=(group, slot_range[0], slot_range[1]), spans_only=True, runs=False
                    )
                    self._read_tail_events(product, Scope(group=group, spans_only=True), slots)
        if ranged:
            assert slot_range is not None and group is not None
            spans = self.spans_overlapping(
                product=product, group=group, start=slot_range[0], end=slot_range[1]
            )
            clipped = [
                [max(first, slot_range[0]), min(stop, slot_range[1]) - 1]
                for span in spans
                for first, stop in span.slot_ranges
                if first < slot_range[1] and stop > slot_range[0]
            ]
            if not clipped:
                return {}
            return {group: tuple((a, b + 1) for a, b in merge_index_ranges(clipped))}
        with self.repo.read_scope():
            summary = self.repo.checkpoint_summary(product, Scope(group=group, spans_only=True))
            if summary is not None and not summary.needed:
                manifest = summary.manifest
                families = [group_family(group)] if group is not None else sorted(manifest.groups)
                covers = {
                    manifest.groups[family]: group_cover(manifest, family)
                    for family in families
                    if family in manifest.groups
                }
                # An empty cover cannot tell spans without slots from no span: list them.
                if all(covers.values()):
                    return covers
            spans = self.list_spans(product=product, chunk_type="span", group=group)
        ranges: dict[str, list[list[int]]] = {}
        for span in spans:
            name = (span.meta or {}).get("group")
            if isinstance(name, str):
                found = ranges.setdefault(name, [])
                # merge_index_ranges merges inclusive pairs, so each range goes in as [first, last].
                found.extend([first, stop - 1] for first, stop in span.slot_ranges)
        return {
            name: tuple((first, last + 1) for first, last in merge_index_ranges(found))
            for name, found in ranges.items()
        }

    def _read_tail_events(self, product: str, scope: Scope, slots: Scope) -> None:
        """Read the events of the tail entries that `scope` needs and that take effect.

        A ranged question skips the entries outside its slots and calls this to refuse a damaged
        run record as the whole-product question does. The walk follows the tail only, no
        block of the group. It skips a completion created more than the ledger window after its
        `seen`, a second terminal entry of an attempt, and an entry whose attempt won in the
        checkpoint. An entry that may move under the question is read unless one of these rules
        it out. `slots` is the ranged scope: it loads the blocks of the question's slots, whose
        winners answer the last rule. When the checkpoint cannot say, nothing is read here and the
        entry is left to the history read that follows, which replays the ledger only when its
        own blocks are unreadable.

        Raises:
            ControlPlaneCorruptionError: A segment of a needed tail entry is damaged.
        """
        state = self.repo.checkpoint_state(product, slots)
        if state is None or state.prior is None:
            return
        view = self.repo.ledger_view(product)
        won: set[tuple[str, str | None]] = set()
        for n in range(state.n + 1, view.head + 1):
            entry = view.ledger.read(n)
            if entry is None or not entry.is_terminal or entry.key in won:
                continue
            if entry.seen is not None and entry.n - entry.seen > LEDGER_WINDOW:
                continue
            won.add(entry.key)
            if entry.puts_spans_in_effect and (
                entry_needed(entry, scope) or may_move(entry, scope)
            ):
                try:
                    if state.prior.won(entry):
                        continue
                except CheckpointDamageError:
                    return
                self.repo._read_entry_events(product, entry)

    def mark_chunks_replaced(
        self,
        chunk_keys: list[str],
        product: str,
        timestamp: float,
        *,
        meta_updates_by_key: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Mark chunk records as replaced with a timestamp."""
        return self.repo.mark_chunks_replaced(
            chunk_keys,
            product,
            timestamp,
            meta_updates_by_key=meta_updates_by_key,
        )

    def list_runs(self, *, product: str, status: str | None = None) -> list[RunInfo]:
        """List runs for a product, of one `status` when it is given.

        ``RunInfo.timestamps_skipped`` is read from the projected run entry
        (``run.json``) and does not require scanning the run WAL.
        """
        return self.repo.list_runs(product=product, status=status)

    def has_runs(self, *, product: str) -> bool:
        """Tell whether the product records any run, whatever its state.

        In the ledger layout a run counts once it is numbered, failed runs included, or while
        its attempt marker stays; a run refused before its first payload write does not.
        """
        if self.repo._layout(product) is LayoutMode.LEDGER:
            return self.repo.has_numbered_or_marked_runs(product)
        return bool(self.repo.list_runs(product=product))

    def stale_runs(self, *, product: str) -> tuple[RunInfo, ...]:
        """Return the started runs whose record has not been updated within the stale threshold.

        Raises:
            ControlPlaneCorruptionError: A run of the product cannot be read.
        """
        return tuple(self.repo.list_stale_runs(product=product))

    def claim_coord_materialization_window(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        windows_by_group: dict[str, tuple[int, int]],
        coord_chunk_sizes: dict[str, int],
        slot_group: str | None = None,
        meta: dict[str, Any] | None = None,
        whole_extent_groups: Mapping[str, int] | None = None,
    ) -> ClaimHandle:
        """Atomically reject overlapping coord-chunk peers and return a live claim.

        Under a single write-domain claim lock, this checks every windowed
        group against active peer runs using that group's own coordinate
        chunk geometry, rejects any window that touches a peer-owned
        coordinate chunk, then records this run as started while the claim is
        still held. The run admission claim is held from the comparison to the
        start record, as every run start holds it.

        ``whole_extent_groups`` maps a group to its slot count when this run
        writes the group's engine-owned arrays whole: every live ranged peer
        on that group conflicts, whatever its window, and the recorded run
        range covers ``[0, slot count)``.

        If this method raises, the claim is released and no terminalization is
        needed: a peer refusal registers no run, and an exclusive maintenance
        refusal (`ProductUnderMaintenanceError`) and a failed release of the
        admission claim have already recorded the run failed with no ledger
        number. If it returns normally, the caller must release the returned
        handle after materialization and record a terminal run state on every
        exit path.
        """
        domain = WriteDomain(
            product=product,
            category="coord_materialization",
            name="all",
        )

        handle = self.acquire_claim(product=product, domain=domain, owner_id=run_id)
        try:
            # Held from the peer comparison to the start record, as every run start holds it.
            with self.run_admission(product=product, owner_id=run_id) as admission:
                admission.acquire()
                whole = dict(whole_extent_groups or {})
                self._refuse_coord_peers(
                    product=product,
                    run_id=run_id,
                    windows_by_group=windows_by_group,
                    coord_chunk_sizes=coord_chunk_sizes,
                    whole_extent_groups=whole,
                )
                claimed = [*windows_by_group.values(), *((0, extent) for extent in whole.values())]
                hull = (min(window[0] for window in claimed), max(window[1] for window in claimed))
                start: dict[str, Any] = {
                    "product": product,
                    "run_id": run_id,
                    "output_path": output_path,
                    "output_format": output_format,
                    "size": hull[1] - hull[0],
                    "meta": meta or {},
                    "slot_range": hull,
                    "slot_group": slot_group,
                }
                self.record_run_started(**start)
                admission.started(lambda error: self._record_refused_start(**start, error=error))
        except BaseException:
            handle.release()
            raise
        return handle

    def _refuse_coord_peers(
        self,
        *,
        product: str,
        run_id: str,
        windows_by_group: dict[str, tuple[int, int]],
        coord_chunk_sizes: dict[str, int],
        whole_extent_groups: Mapping[str, int],
    ) -> None:
        """Refuse a materialization window that meets an unfinished peer run.

        Raises:
            ConfigurationError: A serial peer is unfinished, a window touches a coordinate chunk
                of a ranged peer, or a ranged peer is live on a group written whole.
        """
        # Function-scope import: avoid module-level cycle with core.zarr.
        from firecube.core.zarr.guard.chunk_geometry import chunk_axis_range

        unfinished = self.repo.unfinished_runs_strict(product=product, upgrade=True)
        all_peers = [peer for peer in unfinished if peer.run_id != run_id]
        serial_peers = [peer for peer in all_peers if peer.slot_range is None]
        ranged_peers = [peer for peer in all_peers if peer.slot_range is not None]
        # Serial (non-range) runs own the full extent by convention; keep
        # symmetric with resume_guard._check_non_terminal_runs (reverse leg).
        if serial_peers:
            raise self._peer_refusal(product, serial_peers[0])
        for group, window in windows_by_group.items():
            chunk_size = coord_chunk_sizes.get(group)
            if chunk_size is None:
                continue
            proposed_chunks = chunk_axis_range(window[0], window[1], chunk_size)
            if not proposed_chunks:
                continue  # An empty window touches no coordinate chunk.
            for peer in ranged_peers:
                peer_range = peer.slot_range
                assert peer_range is not None
                peer_chunks = chunk_axis_range(peer_range[0], peer_range[1], chunk_size)
                # Both windows widen to the coordinate chunks they touch before the comparison.
                if not peer_chunks or not scopes_meet(
                    _chunk_bounds(proposed_chunks, chunk_size),
                    group,
                    _chunk_bounds(peer_chunks, chunk_size),
                    peer.slot_group,
                ):
                    continue
                overlap = sorted(set(proposed_chunks) & set(peer_chunks))
                elapsed = "unknown"
                if peer.started_at:
                    elapsed_s = datetime.now(tz=UTC).timestamp() - float(peer.started_at)
                    elapsed = f"{elapsed_s:.0f}s"
                product_uri = self.get_product_root(product)
                raise ConfigurationError(
                    Message(
                        "group {group!r} window [{slot_window[0]}, {slot_window[1]}) "
                        "touches coordinate chunk(s) {overlap} owned by run {run_id} "
                        "(state: {status}, materializing for {elapsed}); "
                        "if this run is confirmed dead, abandon it explicitly, then "
                        "re-run preallocate. Automatic timeout is not implemented.\n"
                        "  {abandon}",
                        group=group,
                        slot_window=(window[0], window[1]),
                        overlap=overlap,
                        run_id=peer.run_id,
                        status=peer.status,
                        elapsed=elapsed,
                        abandon=_abandon_operation(product_uri, peer.run_id),
                        product=product,
                        product_uri=product_uri,
                    )
                )
        for group in whole_extent_groups:
            for peer in ranged_peers:
                # Preallocate writes the group's engine-owned arrays whole: no range of its own.
                if not scopes_meet(None, group, peer.slot_range, peer.slot_group):
                    continue
                peer_range = peer.slot_range
                assert peer_range is not None
                product_uri = self.get_product_root(product)
                raise ConfigurationError(
                    Message(
                        "group {group!r} has engine-owned arrays, which preallocate writes "
                        "whole, but run {run_id} is live on window "
                        "[{slot_window[0]}, {slot_window[1]}) (state: {status}); wait for "
                        "it to finish, or if it is confirmed dead abandon it explicitly, "
                        "then re-run preallocate. Automatic timeout is not implemented.\n"
                        "  {abandon}",
                        group=group,
                        run_id=peer.run_id,
                        slot_window=(peer_range[0], peer_range[1]),
                        status=peer.status,
                        abandon=_abandon_operation(product_uri, peer.run_id),
                        product=product,
                        product_uri=product_uri,
                    )
                )

    def refuse_unscoped_start(self, *, product: str, run_id: str) -> None:
        """Refuse a run that records no slot range and no group while another run is unfinished.

        Such a run's scope meets every unfinished run, stale or not. Call it under the run
        admission claim, before the start record.

        Raises:
            ConfigurationError: Another run is unfinished; the refusal names it and its abandon.
            ControlPlaneCorruptionError: A run of the product cannot be read.
        """
        for peer in self.repo.unfinished_runs_strict(product=product, upgrade=True):
            if peer.run_id != run_id and scopes_meet(None, None, peer.slot_range, peer.slot_group):
                raise self._peer_refusal(product, peer)

    def _peer_refusal(self, product: str, peer: RunInfo) -> ConfigurationError:
        """Return the refusal of a full-extent preallocate beside the unfinished run `peer`."""
        elapsed = "unknown"
        if peer.started_at:
            elapsed_s = datetime.now(tz=UTC).timestamp() - float(peer.started_at)
            elapsed = f"{elapsed_s:.0f}s"
        product_uri = self.get_product_root(product)
        if peer.slot_range is None:
            return ConfigurationError(
                Message(
                    "conflicting serial ingest run {run_id} is live "
                    "(holds full extent; state: {status}, running for {elapsed}); "
                    "if this run is confirmed dead, abandon it explicitly, then re-run "
                    "preallocate. Automatic timeout is not implemented.\n  {abandon}",
                    run_id=peer.run_id,
                    status=peer.status,
                    elapsed=elapsed,
                    abandon=_abandon_operation(product_uri, peer.run_id),
                    product=product,
                    product_uri=product_uri,
                )
            )
        return ConfigurationError(
            Message(
                "conflicting ingest run {run_id} is live on window "
                "[{slot_window[0]}, {slot_window[1]}) (state: {status}, running for {elapsed}), "
                "and preallocate writes the full extent; if that run is confirmed dead, abandon "
                "it explicitly, then re-run preallocate. Automatic timeout is not implemented.\n"
                "  {abandon}",
                run_id=peer.run_id,
                slot_window=(peer.slot_range[0], peer.slot_range[1]),
                status=peer.status,
                elapsed=elapsed,
                abandon=_abandon_operation(product_uri, peer.run_id),
                product=product,
                product_uri=product_uri,
            )
        )

    def time_coverage_summary(
        self, product: str, *, meta: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        """Return per-group time range boundaries and span counts for a product.

        Each entry is ``{"group": str, "time_min": str, "time_max": str,
        "span_count": int, "total_timestamps_written": int}``, sorted by group.
        Used by ``ResumeGuard`` for overlap detection and by operators for
        coverage diagnostics.

        Inherits the active-span dedupe from `list_spans`: during a
        force-reingest in-flight window, only the highest-``run_id`` active
        span per slice contributes to the per-group totals, so coverage is
        not double-counted.
        """
        spans = self.list_spans(
            product=product, chunk_type="span", include_replaced=False, meta=meta
        )
        groups: dict[str, dict[str, Any]] = {}
        for span in spans:
            span_meta = span.meta or {}
            group = span_meta.get("group", "unknown")
            t_min = span_meta.get("time_min")
            t_max = span_meta.get("time_max")
            tw = 0
            if isinstance(span.record, dict):
                span_data = span.record.get("span", {})
                if isinstance(span_data, dict):
                    tw = int(span_data.get("timestamps_written", 0))

            if group not in groups:
                groups[group] = {
                    "group": group,
                    "time_min": t_min,
                    "time_max": t_max,
                    "span_count": 0,
                    "total_timestamps_written": 0,
                }
            entry = groups[group]
            entry["span_count"] += 1
            entry["total_timestamps_written"] += tw
            if t_min and (entry["time_min"] is None or t_min < entry["time_min"]):
                entry["time_min"] = t_min
            if t_max and (entry["time_max"] is None or t_max > entry["time_max"]):
                entry["time_max"] = t_max
        return sorted(groups.values(), key=lambda x: x["group"])

    def abandon_run(
        self,
        *,
        product: str,
        run_id: str,
        reason: str,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Abandon a run and release the write claims it owns; data stays untouched.

        It records a started or damaged run as abandoned first; a terminal run keeps its
        status. In the ledger layout it tombstones the marker of the attempt `run.json` names,
        numbers the abandon and reads back whether a completion came first; the marker stays
        until its attempt exits or the stale sweep retires it. A terminal run whose segments do
        not parse is damaged (see `read_run`).
        A damaged run gets a fresh run.json. A run entry that is a file, or a `run.json`
        that is a directory, is removed first. Either way, it then deletes every claim of
        the product whose owner resolves to this run alone.

        A claim owner id resolves through its candidates: the id itself and each prefix
        ending just before a `:`. The single candidate recorded as a run owns the claim.

        Args:
            product: Product name.
            run_id: Run to abandon.
            reason: Operator reason, recorded with the abandon.
            meta: Extra metadata for the terminal record.

        Returns:
            `product`, `run_id`, `status` and `abandoned` (False when the run was already
            terminal), plus `released_claims`, the deleted claim domains, and
            `skipped_claims`, the domains left because their owner is ambiguous or changed.
            Both lists are sorted and always present.

        Raises:
            ManifestError: The run is not recorded for the product, or the claims cannot be
                listed after the abandon is recorded; the message then says to run it again.
            RunAlreadyTerminalError: In the ledger layout, the attempt completed before the
                abandon; nothing more is written.
        """
        outcome = self.repo.abandon_unwritable_run(
            product=product, run_id=run_id, reason=reason, meta=meta
        )
        if outcome is None:
            outcome = self.repo.abandon_run(
                product=product,
                run_id=run_id,
                reason=reason,
                meta=meta,
                refuse_damaged=False,
            )
        released, skipped = self._release_run_claims(
            product=product, run_id=run_id, status=str(outcome.get("status"))
        )
        return {**outcome, "released_claims": released, "skipped_claims": skipped}

    def read_run(self, *, product: str, run_id: str) -> RunInfo:
        """Read one run by id, as `abandon_run` judges it before it writes.

        Its segments are read too when run.json records a terminal status: a terminal run
        whose segments do not parse is `damaged`, with `error` `unreadable_run_segment`, and
        keeps its recorded `completed_at`. Writes nothing.

        Raises:
            ManifestError: The run is not recorded for the product.
            ControlPlaneCorruptionError: Storage cannot read the run.
        """
        return self.repo._read_run(product=product, run_id=run_id)[0]

    def _resolve_claim_owner(self, *, product: str, owner_id: str) -> ClaimOwner:
        """Return the recorded runs among the candidates of a claim owner id, via the repository.

        A damaged candidate is a recorded run. Storage errors propagate.
        """
        return self.repo.resolve_claim_owner(product=product, owner_id=owner_id)

    def _list_claims_to_release(
        self, *, product: str, recovery: Callable[[], str]
    ) -> list[ClaimInfo]:
        """List the product's claims from a fresh listing, for a release.

        A listing error raises ManifestError naming the product, the error and then the text
        `recovery` returns. A ManifestError, including a malformed claim file, propagates.
        """
        try:
            return self.repo.list_product_claims(product=product)
        except ManifestError:
            raise
        except Exception as exc:
            raise ManifestError(
                Message(
                    "The write claims of {product} could not be listed: {error}.\n{recovery}",
                    product=product,
                    error=str(exc),
                    recovery=recovery(),
                )
            ) from exc

    def _release_claims(
        self,
        *,
        product: str,
        claims: Iterable[ClaimInfo],
        decide: Callable[[ClaimOwner], Literal["release", "skip"] | None],
        stale_only: bool = False,
        dry_run: bool = False,
    ) -> tuple[list[str], list[str]]:
        """Release or skip each listed claim as `decide` says for its resolved owner.

        Resolves each distinct owner id once. A claim to release that changed since the
        listing is skipped instead; one already gone is in neither list. With `stale_only`,
        a claim that is fresh when re-read, or whose heartbeat moved, is skipped too.

        With `dry_run` it deletes nothing and judges `stale_only` on the listed claim.
        Returns the released and the skipped domains, sorted.
        """
        service = self.repo.claims
        assert service is not None
        owners: dict[str, ClaimOwner] = {}
        released: list[str] = []
        skipped: list[str] = []
        for claim in claims:
            owner = owners.get(claim.owner_id)
            if owner is None:
                owner = self._resolve_claim_owner(product=product, owner_id=claim.owner_id)
                owners[claim.owner_id] = owner
            decision = decide(owner)
            if decision == "skip":
                skipped.append(claim.domain)
            elif decision == "release" and dry_run:
                kept = stale_only and not claim.stale
                (skipped if kept else released).append(claim.domain)
            elif decision == "release":
                outcome = service.release_claim_if_unchanged(
                    product=product, claim=claim, stale_only=stale_only
                )
                if outcome == "released":
                    released.append(claim.domain)
                elif outcome == "changed":
                    skipped.append(claim.domain)
        return sorted(released), sorted(skipped)

    def _release_run_claims(
        self, *, product: str, run_id: str, status: str
    ) -> tuple[list[str], list[str]]:
        """Delete the claims whose owner resolves to `run_id` alone, after its abandon.

        Considers only owners equal to `run_id` or starting with `run_id:`; any other recorded
        run among an owner's candidates leaves the claim skipped. Lists the claims strictly:
        a listing error raises ManifestError saying the run is recorded `status` and that
        running the abandon again releases its claims.
        """

        def recovery() -> Message:
            product_uri = self.get_product_root(product)
            return Message(
                "Run {run_id} is recorded {status}; run the abandon again to release its "
                "claims:\n  {abandon}",
                run_id=run_id,
                status=status,
                abandon=_abandon_operation(product_uri, run_id),
                product_uri=product_uri,
            )

        claims = [
            claim
            for claim in self._list_claims_to_release(product=product, recovery=recovery)
            if claim.owner_id == run_id or claim.owner_id.startswith(f"{run_id}:")
        ]

        def decide(owner: ClaimOwner) -> Literal["release", "skip"]:
            return "release" if owner.run is not None and owner.run.run_id == run_id else "skip"

        return self._release_claims(product=product, claims=claims, decide=decide)

    def create_deletion_plan(
        self,
        pattern: str | None = None,
        product: str | None = None,
        before: datetime | None = None,
        after: datetime | None = None,
        chunk_type: str | None = None,
        status: str | None = None,
        include_metadata: bool = False,
        *,
        meta: dict[str, Any] | None = None,
        filter_fn: Callable[[SpanInfo], bool] | None = None,
        time_overlaps: tuple[str, str] | None = None,
        refuse_unparseable: bool = False,
    ) -> DeletionPlan:
        """Build a deletion plan for chunks matching the given criteria.

        With ``refuse_unparseable`` a time filter raises ``UnparseableSpanBoundsError`` on a
        span whose bounds do not parse, instead of leaving it out.
        """
        return self.deletion_engine.create_deletion_plan(
            pattern,
            product,
            before,
            after,
            chunk_type,
            status,
            include_metadata,
            meta=meta,
            filter_fn=filter_fn,
            time_overlaps=time_overlaps,
            refuse_unparseable=refuse_unparseable,
        )

    def execute_deletion(
        self,
        plan: DeletionPlan,
        delete_storage: bool = True,
        delete_manifest: bool = True,
        storage_config: StorageConfig | None = None,
        dry_run: bool = False,
        *,
        holder_run_id: str | None = None,
        generations: Mapping[str, Generation | None] | None = None,
    ) -> dict[str, Any]:
        """Execute a deletion plan, optionally removing storage and manifest entries.

        Pass `holder_run_id` to delete as the owner of each product's exclusive maintenance
        claim, and `generations` to refuse a plan whose records changed. See
        :meth:`DeletionEngine.execute_deletion`.
        """
        return self.deletion_engine.execute_deletion(
            plan,
            delete_storage,
            delete_manifest,
            storage_config,
            dry_run,
            holder_run_id=holder_run_id,
            generations=generations,
        )

    def delete_spans(
        self,
        spans: Iterable[SpanInfo],
        *,
        dry_run: bool = False,
        force: bool = False,
        yes_i_really_mean_it: bool = False,
        update_manifest: bool = True,
        update_state: bool = True,
        time_dim_name: str | None = None,
        holder_run_id: str | None = None,
        generations: Mapping[str, Generation | None] | None = None,
    ) -> dict[str, Any]:
        """Delete specific span records with optional dry-run and manifest updates.

        ``yes_i_really_mean_it`` acknowledges the collateral-span guard that
        blocks force-deletion when other active spans share the same physical
        chunk keys. Pass ``holder_run_id`` to delete as the owner of the product's
        exclusive maintenance claim, and ``generations`` to refuse spans that changed
        since they were listed. See :meth:`DeletionEngine.delete_spans`.
        """
        return self.deletion_engine.delete_spans(
            spans,
            dry_run=dry_run,
            force=force,
            yes_i_really_mean_it=yes_i_really_mean_it,
            update_manifest=update_manifest,
            update_state=update_state,
            time_dim_name=time_dim_name,
            holder_run_id=holder_run_id,
            generations=generations,
        )

    def write_checkpoint(self, product: str) -> dict[str, Any]:
        """Write the checkpoint at the head of the product's ledger; repair a damaged block.

        It also reads the `run.json` of every run that has a winning entry and no run summary,
        at an unmoved head too, and stores the summary that a final record allows.
        Returns the checkpoint number, the ledger head, the manifest and the repaired blocks.

        Raises:
            ProductLabelMismatchError: The store records another label. Nothing is written.
            LayoutUnknownError: The store names a layout this version does not write.
            ManifestError: Claims or unfinished runs exist; nothing is written.
        """
        self.repo.open_for_writing(product)
        self._stamp_label(product)
        return self.repo.write_checkpoint(product)

    def ledger_head(self, product: str) -> int:
        """Return the head of the product's ledger; read only, 0 before the ledger layout."""
        return self.repo.ledger_head(product)

    def compact_status(self, product: str) -> dict[str, Any]:
        """Report the checkpoint of the product: its number, the ledger head, the tail and age.

        Raises:
            ManifestError: The hint or the manifest it names is missing or damaged.
        """
        status = self.repo.checkpoint_status(product)
        if status.get("exists"):
            status["age_human"] = _format_duration(float(status.get("age_seconds") or 0.0))
        return status

    def acquire_claim(
        self,
        *,
        product: str,
        domain: WriteDomain,
        owner_id: str,
        describe_conflict: bool = True,
        incarnation: str | None = None,
    ):
        """Acquire an exclusive write claim for a domain.

        Pass ``describe_conflict=False`` when the caller catches the conflict and retries.
        Pass a fresh ``incarnation`` to know the record's incarnation before the create;
        without one, the claim service generates it.

        Raises:
            ClaimConflictError: Another owner holds the claim. With ``describe_conflict`` the
                message names that owner's run and status, then the commands that release it.
        """
        try:
            return self.repo.acquire_claim(
                product=product, domain=domain, owner_id=owner_id, incarnation=incarnation
            )
        except ClaimConflictError as exc:
            if not describe_conflict:
                raise
            raise self._described_conflict(product=product, domain=domain, conflict=exc) from exc

    def run_admission(
        self, *, product: str, owner_id: str, latch: ClaimLossLatch | None = None
    ) -> RunAdmission:
        """Return the scope of one start's hold of `<product>:run_admission:all`; it takes nothing yet.

        Pass the run's `latch` so that a loss of the claim reaches it. See `RunAdmission` for
        the order of the calls in its block.
        """
        return RunAdmission(self, product=product, owner_id=owner_id, latch=latch)

    def _described_conflict(
        self, *, product: str, domain: WriteDomain, conflict: ClaimConflictError
    ) -> ClaimConflictError:
        """Return `conflict` with the holder of the claim and the commands that release it."""
        return ClaimConflictError(
            Message(
                "{conflict}\n{detail}",
                conflict=str(conflict) if conflict.message is None else conflict.message,
                detail=self._claim_conflict_detail(product=product, domain=domain),
            )
        )

    def _claim_conflict_detail(self, *, product: str, domain: WriteDomain) -> str:
        """Describe who holds a conflicting claim and how to release it; never raises.

        Re-reads the claim, resolves its owner to a recorded run and names the clear
        operation, plus the abandon operation when exactly one run owns the claim.
        """
        try:
            product_uri = self.get_product_root(product)
        except Exception as exc:
            return Message(
                "The product root could not be resolved: {error}.",
                error=str(exc),
                product=product,
            )
        try:
            service = self.repo.claims
            assert service is not None
            claim = service.read_claim_by_domain(product=product, domain=domain.identifier)
        except Exception as exc:
            return Message(
                "The claim could not be read: {error}.\n"
                "If no process of its owner is running, clear the claim:\n  {clear}",
                error=str(exc),
                clear=_clear_operation(product_uri, domain.identifier, force=False),
                product=product,
                product_uri=product_uri,
                claim_domain=domain.identifier,
            )
        if claim is None:
            return "The claim was released after the conflict; retry."
        clear = _clear_operation(product_uri, domain.identifier, force=not claim.stale)
        abandon: str = ""
        try:
            owner = self._resolve_claim_owner(product=product, owner_id=claim.owner_id)
            if owner.run is not None:
                run = owner.run
                who = Message(
                    "Owner {claim_owner} is run {run_id} (status: {status}{stale}).",
                    claim_owner=claim.owner_id,
                    run_id=run.run_id,
                    status=run.status,
                    stale=", stale" if run.stale else "",
                )
                abandon = Message(
                    "\nor abandon run {run_id}, which releases the claims it alone owns:"
                    "\n  {abandon}",
                    run_id=run.run_id,
                    abandon=_abandon_operation(product_uri, run.run_id),
                )
            elif owner.ambiguous:
                who = Message(
                    "Owner {claim_owner} matches more than one recorded run: {candidates}.",
                    claim_owner=claim.owner_id,
                    candidates=", ".join(run.run_id for run in owner.runs),
                )
            else:
                who = Message(
                    "Owner {claim_owner} is not a recorded run of this product.",
                    claim_owner=claim.owner_id,
                )
        except Exception as exc:
            who = Message(
                "The run status of owner {claim_owner} could not be read: {error}.",
                claim_owner=claim.owner_id,
                error=str(exc),
            )
            abandon = ""
        return Message(
            "{who}\nIf no process of that owner is running, clear the claim:\n  {clear}{abandon}",
            who=who,
            clear=clear,
            abandon=abandon,
            product=product,
            product_uri=product_uri,
            claim_domain=domain.identifier,
            claim_owner=claim.owner_id,
        )

    def held_claims(self, *, product: str) -> tuple[ClaimInfo, ...]:
        """Return every held write claim of the product, stale ones included, from a fresh listing.

        Raises:
            ControlPlaneCorruptionError: A claim file cannot be read or parsed.
        """
        return tuple(self.repo.list_product_claims(product=product))

    def stale_claims(self, *, product: str) -> tuple[ClaimInfo, ...]:
        """Return the product's write claims whose heartbeat is older than their threshold."""
        return tuple(self.repo.list_stale_claims(product=product))

    def find_claim(self, *, product: str, domain_id: str) -> ClaimInfo | None:
        """Read the claim on `domain_id` by its key, or return `None` when nobody holds it.

        Raises:
            ControlPlaneCorruptionError: The claim record cannot be read or parsed.
        """
        return self.repo.read_claim_by_domain(product=product, domain=domain_id)

    def find_claims(self, *, product: str, domain_ids: Iterable[str]) -> tuple[ClaimInfo, ...]:
        """Read the claim on each of `domain_ids` by its key; return the held ones, in that order.

        Reads the product label once and one record per distinct id; it never lists the claims.

        Raises:
            ControlPlaneCorruptionError: A claim record cannot be read or parsed.
            ProductLabelMismatchError: The store records another product label.
        """
        if self.repo.claims is None:
            self.repo._ensure_bound()
        assert self.repo.claims is not None
        return tuple(self.repo.claims.read_claims_by_domain(product=product, domains=domain_ids))

    def top_level_directories(self, *, product: str) -> tuple[str, ...]:
        """Return the directory names at the top of the product root, `.firecube` left out.

        One fresh listing of the root; nothing below it is listed or read. An absent root
        lists as none. The names are sorted.
        """
        fs, control = self.repo._control_fs(product)
        try:
            entries = fs.ls(control.parent(), detail=True, refresh=True)
        except FileNotFoundError:
            return ()
        names = {
            str(entry["name"]).rstrip("/").rpartition("/")[2]
            for entry in entries
            if isinstance(entry, Mapping) and entry.get("type") == "directory"
        }
        return tuple(sorted(name for name in names if name and name != CONTROL_DIRNAME))

    def blocking_runs(self, *, product: str, exempt: Collection[str] = ()) -> BlockingRuns:
        """Return the runs that refuse a maintenance admission of the product.

        In the ledger layout every attempt marker refuses, tombstoned or not, stale or not,
        whatever `run.json` says: one listing of `attempts/` and one read per marker, then a
        fresh `run.json` read per blocking run for the refusal text. Any other layout answers
        with the started and damaged runs of `unfinished_runs`. Runs in `exempt` never block,
        and their markers are not read.

        Raises:
            ControlPlaneCorruptionError: The run scan of a store before the ledger fails.
            OSError: `attempts/` cannot be listed; nothing is admitted.
        """
        if self.repo._layout(product) is not LayoutMode.LEDGER:
            found = self.unfinished_runs(product=product, upgrade=False)
            return BlockingRuns(
                runs=tuple(run for run in found.runs if run.run_id not in exempt),
                unreadable=tuple(item for item in found.unreadable if item[0] not in exempt),
            )
        fs, control = self.repo._control_fs(product)
        views: dict[str, list[MarkerView]] = {}
        unreadable: dict[str, str] = {}
        for run_id, attempt in list_markers(fs, control):
            if run_id in exempt:
                continue
            uri = marker_uri(control, run_id, attempt)
            try:
                marker = read_marker(fs, uri)
            except ControlPlaneCorruptionError as exc:
                unreadable.setdefault(run_id, f"attempt marker {attempt} not read: {exc}")
                continue
            if marker is not None:  # a marker gone since the listing: its attempt ended
                views.setdefault(run_id, []).append(MarkerView(run_id, attempt, uri, *marker))
        runs: list[RunInfo] = []
        for run_id, marked in sorted(views.items()):
            if run_id in unreadable:
                continue
            try:
                runs.append(self._marked_run(product, run_id, marked))
            except (RunReadError, ValueError) as exc:
                unreadable[run_id] = str(exc)
        return BlockingRuns(
            runs=tuple(runs),
            unreadable=tuple(sorted(unreadable.items())),
            tombstoned=frozenset(
                run_id for run_id, found in views.items() if all(v.tomb for v in found)
            ),
            marked=True,
        )

    def _marked_run(self, product: str, run_id: str, views: Sequence[MarkerView]) -> RunInfo:
        """The run that holds `views`, read fresh; its age is the newest marker `hb`.

        Raises:
            RunReadError: Storage could not read the run.
            ValueError: `run_id` is no valid run id.
        """
        repo = self.repo
        assert repo._resolver is not None and repo._wal_reader is not None
        run_dir, run_uri = run_dir_for(repo._resolver, product, run_id)
        entry = repo._wal_reader.read_fresh_run_entry(
            product=product, run_dir=run_dir, run_uri=run_uri, run_id=run_id
        )
        base = entry if entry is not None else {"status": RunState.STARTED.value}
        info = repo._run_info_from_entry(product, {**base, "run_id": run_id})
        if info.is_damaged:
            return info
        heartbeat = max(view.heartbeat for view in views)
        return replace(info, updated_at=heartbeat, stale_threshold_s=int(ATTEMPT_STALE_S))

    def clear_claim(self, *, product: str, domain_id: str, force: bool = False) -> bool:
        """Release a write claim by domain ID."""
        self.repo.open_for_writing(product)
        return self.repo.clear_claim(product=product, domain_id=domain_id, force=force)

    def clear_stale_claims(self, *, product: str, dry_run: bool = True) -> ClearSweepResult:
        """Bulk-clear stale write claims for a product with mutation-time re-check.

        Between preview (``stale_claims``) and mutation (``release_claim_if_unchanged``),
        a live pod could refresh a previously stale claim or another operator
        could delete it. Each mutation re-reads the current domain directly and
        only clears domains that remain stale AND present; live claims are never
        forcibly overridden. The mutation retires only the previewed acquisition, so a
        claim renewed or retaken since the preview lands in ``skipped_fresh``. The sweep
        continues past a single-claim race. It collects no errors: a read or retirement
        I/O error propagates and aborts the sweep. A store without a label stamp gets
        one before the first retirement; another recorded label raises
        ProductLabelMismatchError.
        """
        result = ClearSweepResult()
        stale = self.stale_claims(product=product)
        result.previewed = [claim.domain for claim in stale]
        if dry_run:
            return result
        if self.repo.claims is None:
            self.repo._ensure_bound()
        assert self.repo.claims is not None
        if stale:
            self.repo.open_for_writing(product)
            # Stamp before the first retire, so each re-check below reads the stamp only.
            self._stamp_label(product)
        for claim in stale:
            current = self.repo.claims.read_claim_by_domain(product=product, domain=claim.domain)
            if current is None:
                result.skipped_missing.append(claim.domain)
                continue
            if current.last_heartbeat_at != claim.last_heartbeat_at or not current.stale:
                result.skipped_fresh.append(claim.domain)
                continue
            # Retire only the previewed acquisition: a successor that took the domain since
            # the preview reads as changed, never as cleared.
            outcome = self.repo.claims.release_claim_if_unchanged(
                product=product, claim=claim, stale_only=True
            )
            if outcome == "released":
                result.cleared.append(claim.domain)
            elif outcome == "changed":
                result.skipped_fresh.append(claim.domain)
            else:
                result.skipped_missing.append(claim.domain)
        return result

    # ------------------------------------------------------------------
    # Resolved index: control-plane authoritative current.json.
    # ------------------------------------------------------------------

    def find_index_record(self, *, product: str) -> ResolvedIndexRecord | None:
        """Read the stored resolved-index record by its key, or return `None` when absent."""
        control_root_uri = self.repo.get_control_root_uri(product)
        _fs, control_root = self.repo._get_fs(control_root_uri)
        current_json = control_root.join(INDEX_DIRNAME).join(INDEX_CURRENT_FILENAME)
        try:
            with _fs.open(current_json, "rb") as fh:
                data = fh.read()
        except FileNotFoundError:
            return None
        return ResolvedIndexRecord.from_json_bytes(data)

    def import_index_record(
        self, *, product: str, record: ResolvedIndexRecord, run_id: str
    ) -> Literal["created", "existing"]:
        """Write *record* verbatim as ``.firecube/index/current.json`` if the product has none.

        The write is create-only: a stored record is never replaced, so a repeat returns
        ``"existing"``. The root attrs mirror is not touched. The caller is the owner *run_id*
        of the product's exclusive maintenance claim.

        Raises:
            ProductUnderMaintenanceError: Another owner than *run_id* holds the claim.
        """
        domain = WriteDomain(product=product, category="resolved_index", name="current")
        outcome: Literal["created", "existing"] = "created"
        with (
            self.acquire_claim(
                product=product, domain=domain, owner_id=run_id, describe_conflict=False
            ),
            self._holding(domain, run_id),
        ):
            self.check_exclusive_maintenance(product=product, owner_id=run_id)
            control_root_uri = self.repo.get_control_root_uri(product)
            _fs, control_root = self.repo._get_fs(control_root_uri)
            index_dir = control_root.join(INDEX_DIRNAME)
            with contextlib.suppress(Exception):
                _fs.makedirs(index_dir, exist_ok=True)
            try:
                _fs.atomic_writer.write_atomic(
                    index_dir.join(INDEX_CURRENT_FILENAME), record.to_json_bytes()
                )
            except FileExistsError:
                outcome = "existing"
        return outcome

    def ensure_resolved_index(
        self,
        *,
        product: str,
        record: ResolvedIndexRecord,
        run_id: str | None = None,
        max_retries: int = 5,
        initial_backoff_s: float = 0.1,
    ) -> tuple[ResolvedIndexRecord, Literal["created", "matched_existing"]]:
        """Ensure ``.firecube/index/current.json`` matches ``record``.

        This is the engine's resolved-index API. It uses a dedicated
        ``resolved_index:current`` write claim and implements the fresh-store
        and matched-existing precedence needed for startup negotiation.

        Raises:
            ProductUnderMaintenanceError: Another owner than ``record.recorded_by_run_id``
                holds the product's exclusive maintenance claim, or it cannot be read.
                The ``resolved_index:current`` claim is released first; no record is written.
        """

        if run_id is not None and run_id != record.recorded_by_run_id:
            raise ValueError(
                "run_id must match record.recorded_by_run_id: "
                f"run_id={run_id!r} recorded_by_run_id={record.recorded_by_run_id!r}"
            )
        if not record.recorded_by_run_id:
            raise ValueError("recorded_by_run_id must be non-empty")
        domain = WriteDomain(product=product, category="resolved_index", name="current")
        backoff = float(initial_backoff_s)
        for attempt in range(int(max_retries) + 1):
            try:
                with (
                    self.acquire_claim(
                        product=product,
                        domain=domain,
                        owner_id=record.recorded_by_run_id,
                        describe_conflict=False,
                    ),
                    self._holding(domain, record.recorded_by_run_id),
                ):
                    # Leaving the block on a refusal releases resolved_index:current.
                    self.check_exclusive_maintenance(
                        product=product, owner_id=record.recorded_by_run_id
                    )
                    return self._apply_resolved_index_precedence(product, record)
            except ClaimConflictError:
                # A loser reads and writes nothing before this check, as the
                # winner checks right after it acquires.
                self.check_exclusive_maintenance(
                    product=product, owner_id=record.recorded_by_run_id
                )
                # 5-row convergence policy of the loser branch.
                #
                # +-----+------------+---------------------+-----------------------+
                # | Row | CP record  | Attrs hash          | Action                |
                # +=====+============+=====================+=======================+
                # | 1   | matches    | absent (None)       | re-mirror + accept    |
                # | 2   | matches    | transient read error| propagate (raise)     |
                # | 3   | matches    | matches             | accept                |
                # | 4   | matches    | mismatches          | reject (drift error)  |
                # | 5   | mismatches | *                   | reject (CP conflict)  |
                # +-----+------------+---------------------+-----------------------+
                #
                # Row 2 is enforced implicitly: ``read_resolved_index_attrs_hash``
                # returns ``None`` for absent stores / missing attrs and re-raises
                # ``PermissionError``/``OSError``/``TimeoutError``/parse errors
                # (transient read failures are categorized separately from absent attrs).
                cp_record = self.find_index_record(product=product)
                if cp_record is not None and cp_record.identity_hash != record.identity_hash:
                    # Row 5: CP mismatch — refuse and audit.
                    self._record_conflict_refused_index_ensured_event(
                        product=product,
                        record=record,
                    )
                    raise ResolvedIndexConflictError(
                        "concurrent write detected with incompatible resolved index: "
                        f"stored={cp_record.identity_hash[:16]} "
                        f"declared={record.identity_hash[:16]}"
                    ) from None
                if cp_record is not None:
                    attrs_hash = self.read_resolved_index_attrs_hash(product=product)
                    if attrs_hash == record.identity_hash:
                        # Row 3: full convergence.
                        return cp_record, "matched_existing"
                    if attrs_hash is None:
                        # Row 1: pre-mirror compat — re-mirror from authoritative
                        # CP record so older cubes without an attrs mirror can
                        # start up cleanly instead of failing loudly.
                        self._mirror_resolved_index_attrs(product, cp_record)
                        return cp_record, "matched_existing"
                    # Row 4: attrs drifted from the authoritative CP record.
                    raise ManifestError(
                        "zarr root attrs have drifted from authoritative resolved-index record: "
                        f"cp_hash={cp_record.identity_hash[:16]} "
                        f"attrs_hash={str(attrs_hash)[:16]!r}"
                    ) from None
                if attempt == int(max_retries):
                    raise ResolvedIndexClaimTimeoutError(
                        f"resolved_index claim held for >{max_retries} retries; "
                        "current.json convergence not observed within retry budget"
                    ) from None
                time.sleep(backoff + random.random() * backoff)
                backoff *= 2
        raise ResolvedIndexClaimTimeoutError(
            "exhausted retries without converging on resolved_index"
        )

    def _apply_resolved_index_precedence(
        self, product: str, record: ResolvedIndexRecord
    ) -> tuple[ResolvedIndexRecord, Literal["created", "matched_existing"]]:
        """Apply the resolved-index precedence matrix under the current claim."""

        cp_record = self.find_index_record(product=product)
        attrs_hash = self.read_resolved_index_attrs_hash(product=product)

        if cp_record is None and attrs_hash is None:
            control_root_uri = self.repo.get_control_root_uri(product)
            _fs, control_root = self.repo._get_fs(control_root_uri)
            index_dir = control_root.join(INDEX_DIRNAME)
            current_json = index_dir.join(INDEX_CURRENT_FILENAME)
            try:
                _fs.makedirs(index_dir, exist_ok=True)
            except Exception:
                self.log.debug(
                    "resolved_index.makedirs_noop",
                    extra={"product": product, "path": str(index_dir)},
                )
            _fs.atomic_writer.write_atomic(current_json, record.to_json_bytes())
            self._mirror_resolved_index_attrs(product, record)
            return record, "created"

        if (
            cp_record is not None
            and cp_record.identity_hash == record.identity_hash
            and attrs_hash == record.identity_hash
        ):
            return cp_record, "matched_existing"

        if (
            cp_record is not None
            and cp_record.identity_hash == record.identity_hash
            and attrs_hash is None
        ):
            self._mirror_resolved_index_attrs(product, cp_record)
            return cp_record, "created"

        if cp_record is None and attrs_hash is not None:
            raise ResolvedIndexAttrsConflictError(
                "zarr root attrs have resolved-index identity hash but no control-plane record"
            )

        if cp_record is not None and cp_record.identity_hash != record.identity_hash:
            self._record_conflict_refused_index_ensured_event(
                product=product,
                record=record,
            )
            raise ResolvedIndexConflictError(
                "plugin declares incompatible resolved index:\n"
                f"{_format_resolved_index_diff(cp_record.index, record.index)}"
            )

        if cp_record is not None and attrs_hash != record.identity_hash:
            raise ResolvedIndexAttrsConflictError(
                "zarr root attrs have drifted from authoritative resolved-index record: "
                f"cp_hash={cp_record.identity_hash[:16]} "
                f"attrs_hash={str(attrs_hash)[:16]!r}"
            )

        raise ManifestError(
            "unhandled resolved-index precedence state (cp_record present, "
            "hashes agree on identity yet no earlier branch matched): "
            f"cp_record={cp_record!r} attrs_hash={attrs_hash!r}"
        )

    def _record_conflict_refused_index_ensured_event(
        self, *, product: str, record: ResolvedIndexRecord
    ) -> None:
        groups_by_name = record.index.get("groups", {}) or {}
        axis_kinds = tuple(sorted({str(g.get("kind", "")) for g in groups_by_name.values()}))
        group_names = tuple(sorted(groups_by_name.keys()))
        try:
            self.record_index_ensured_event(
                IndexEnsuredEvent(
                    run_id=record.recorded_by_run_id,
                    product=product,
                    identity_hash=record.identity_hash,
                    axis_kinds=axis_kinds,
                    groups=group_names,
                    outcome="conflict_refused",
                    timestamp=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                )
            )
        except Exception as exc:
            self.log.error(
                "Failed to record conflict_refused index_ensured WAL audit event for product %s: %s",
                product,
                exc,
            )

    def abandon_stale_runs(
        self, *, product: str, reason: str, dry_run: bool = True
    ) -> AbandonSweepResult:
        """Bulk-abandon stale non-terminal runs for a product with mutation-time re-check.

        Between preview (``list_runs``) and mutation (``abandon_run``), a
        live pod could refresh the run's heartbeat or the run could reach a
        terminal status. Each mutation re-reads the current run entry and only
        abandons runs that remain stale AND non-terminal.
        Runs already terminal are recorded as ``skipped_already_terminal``;
        runs whose heartbeat refreshed are recorded as ``skipped_fresh``. The
        sweep continues past any single-run race so one live pod cannot block
        cleanup of unrelated stale runs.

        The sweep asks `unfinished_runs` once, then lists the claims once, from a fresh listing,
        before it abandons anything. A run storage cannot read raises ControlPlaneCorruptionError. A claim listing error raises ManifestError and abandons
        nothing.

        A damaged run is never abandoned on the ground of age: it lands in `skipped_damaged`,
        listed damaged, damaged when re-read, or damaged when the abandon reads it. A dry run
        reports it the same way.

        A run that holds the product's exclusive maintenance claim, fresh in that listing, is
        live: the sweep records it in `skipped_fresh`. A listed claim that looks stale is read
        again by path before the abandon. A fresh re-read or a moved heartbeat skips the run too.

        After the abandons it resolves a claim's owner only when the owner id, or a `:`
        prefix, names a run it abandoned or a run whose first path component is a `runs/` entry and
        that is not unfinished. One listing
        of `runs/` names finds those, and only when a claim could need it. Other claims stay
        unreported.
        It releases a claim when its owner resolves to one terminal run alone and the claim is
        stale when re-read before the delete. A fresh claim, a moved heartbeat or an ambiguous
        owner leaves the claim in `skipped_claims`. Releasing a stale claim finishes a release
        a crash interrupted.

        A dry run judges each claim as listed. It leaves a run with a fresh exclusive claim out
        of `previewed`, and treats the other stale runs as abandoned. It reports in
        `released_claims` and `skipped_claims` what a committed sweep would do, and deletes and
        abandons nothing.

        In the ledger layout the sweep goes by attempt marker instead; see `_sweep_attempts`.
        A sweep that is no dry run upgrades a store written before the ledger first.
        """
        if not dry_run:
            self.repo.open_for_writing(product)
        if self.repo._layout(product) is LayoutMode.LEDGER:
            return self._sweep_attempts(product=product, reason=reason, dry_run=dry_run)
        result = AbandonSweepResult()
        unfinished = self.repo.unfinished_runs_strict(product=product)
        result.skipped_damaged = [run.run_id for run in unfinished if run.is_damaged]
        stale = [run for run in unfinished if run.stale]
        unfinished_ids = {run.run_id for run in unfinished}
        claims = self._list_claims_to_release(
            product=product,
            recovery=lambda: "No run was abandoned; run the sweep again.",
        )
        exclusive_id = exclusive_maintenance_domain(product).identifier
        exclusive = next((claim for claim in claims if claim.domain == exclusive_id), None)
        if dry_run:
            result.previewed = [
                run.run_id
                for run in stale
                if not self._holds_fresh_exclusive_claim(
                    product=product, run_id=run.run_id, listed=exclusive, reread=False
                )
            ]
            return self._release_sweep_claims(
                product=product,
                result=result,
                claims=claims,
                unfinished=unfinished_ids,
                ended=set(result.previewed),
                dry_run=True,
            )
        result.previewed = [run.run_id for run in stale]
        self.repo._ensure_bound()
        for run in stale:
            try:
                current_entry = self.repo._get_run_entry(product=product, run_id=run.run_id)
            except ControlPlaneCorruptionError:
                raise
            except ManifestError:
                # The run is no longer recorded, so there is nothing left to abandon.
                result.skipped_already_terminal.append(run.run_id)
                continue
            current = self.repo._run_info_from_entry(product, current_entry)
            if current.is_damaged:
                result.skipped_damaged.append(run.run_id)
                continue
            if current.is_terminal:
                result.skipped_already_terminal.append(run.run_id)
                continue
            if not current.stale or self._holds_fresh_exclusive_claim(
                product=product, run_id=run.run_id, listed=exclusive, reread=True
            ):
                result.skipped_fresh.append(run.run_id)
                continue
            try:
                outcome = self.repo.abandon_run(product=product, run_id=run.run_id, reason=reason)
            except ControlPlaneCorruptionError:
                raise
            except ManifestError:
                result.skipped_already_terminal.append(run.run_id)
                continue
            if is_damaged_status(outcome.get("status")):
                # The record turned damaged after the check above; the abandon refused it.
                result.skipped_damaged.append(run.run_id)
                continue
            if not outcome.get("abandoned"):
                result.skipped_already_terminal.append(run.run_id)
                continue
            result.abandoned.append(run.run_id)

        # Outside the ManifestError guard above: a corrupt claim file fails loudly.
        return self._release_sweep_claims(
            product=product,
            result=result,
            claims=claims,
            unfinished=unfinished_ids,
            ended=set(result.abandoned),
            dry_run=False,
        )

    def _sweep_attempts(self, *, product: str, reason: str, dry_run: bool) -> AbandonSweepResult:
        """The stale sweep of the ledger layout, by attempt marker.

        A marker is stale 120 s after its `hb`. A run whose markers are fresh is left; when its
        `run.json` looks stale anyway it lands in `skipped_fresh`. For each stale marker the
        sweep tombstones it while its `hb` is the stale one listed, then settles the attempt:
        a numbered completion found by its `op` is finished, any other attempt is numbered
        abandoned, and `run.json` follows the winning entry. A marker renewed since the
        listing puts the run in `skipped_fresh` and keeps its claims and markers. After every
        tombstone the claims are listed again; a marker goes only when every claim of its run
        in that listing is retired, and only by a delete against the tombstoned version still
        stale. A claim that is fresh, changed or not retired keeps the marker and lands in
        `skipped_claims`; a marker that changed lands its run in `skipped_fresh`. A damaged
        run is never swept: the abandon of each marker reads `run.json` again, and a record
        damaged by then lands the run in `skipped_damaged` with no entry numbered. A marker
        gone before its tombstone abandons nothing; another sweep or its attempt ended it.
        A dry run writes nothing and reports what it would do.

        Raises:
            ManifestError: The markers or the claims cannot be listed; nothing is abandoned.
            ControlPlaneCorruptionError: A run of the product cannot be read.
        """
        reason_text = reason
        result = AbandonSweepResult()
        try:
            views = self.repo.attempt_markers(product)
        except ManifestError:
            raise
        except Exception as exc:
            raise ManifestError(
                f"The attempt markers of {product} could not be listed: {exc}. No run was "
                "abandoned; run the sweep again."
            ) from exc
        claims = self._list_claims_to_release(
            product=product,
            recovery=lambda: "No run was abandoned; run the sweep again.",
        )
        exclusive_id = exclusive_maintenance_domain(product).identifier
        exclusive = next((claim for claim in claims if claim.domain == exclusive_id), None)
        by_run: dict[str, list[MarkerView]] = {}
        for view in views:
            by_run.setdefault(view.run_id, []).append(view)
        fs, control = self.repo._control_fs(product)
        ledger = self.repo.ledger(product)
        now = time.time()
        # Finished attempts first: a run whose entry took effect never waits behind an abandon.
        order = sorted(by_run, key=lambda rid: (not any(v.op for v in by_run[rid]), rid))
        settled_runs: list[tuple[str, list[MarkerView]]] = []
        for run_id in order:
            markers = by_run[run_id]
            try:
                entry = self.repo._get_run_entry(product=product, run_id=run_id)
                info: RunInfo | None = self.repo._run_info_from_entry(product, entry)
            except ControlPlaneCorruptionError:
                raise
            except ManifestError:
                info = None  # the attempt left no run.json yet
            if info is not None and info.is_damaged:
                result.skipped_damaged.append(run_id)
                continue
            stale = [view for view in markers if view.stale(now)]
            if not stale:
                if info is not None and not info.is_terminal and info.stale:
                    result.skipped_fresh.append(run_id)
                continue
            if self._holds_fresh_exclusive_claim(
                product=product, run_id=run_id, listed=exclusive, reread=not dry_run
            ):
                result.skipped_fresh.append(run_id)
                continue
            if dry_run:
                result.previewed.append(run_id)
                released, kept = self._retire_attempt_claims(product, run_id, claims, dry_run=True)
                result.released_claims += released
                result.skipped_claims += kept
                continue
            result.previewed.append(run_id)
            ended_before = info is not None and info.is_terminal
            abandoned = renewed = damaged = False
            ended_attempts: set[str] = set()
            for view in stale:
                settled = settle_attempt(fs, ledger, control, view)
                if settled.outcome is AbandonOutcome.DAMAGED:
                    # run.json turned damaged since the listing: the abandon numbers nothing.
                    damaged = True
                    break
                if settled.outcome is AbandonOutcome.RENEWED:
                    renewed = True
                    continue
                ended_attempts.add(view.attempt)
                if settled.outcome is AbandonOutcome.NO_MARKER:
                    continue  # whoever removed the marker ended the attempt
                winner = settled.winner
                run_meta = control.join(RUNS_DIRNAME, run_id, "run.json")
                record = read_run_record(fs, run_meta, run_id)
                if (
                    settled.outcome is AbandonOutcome.ABANDONED
                    and record is not None
                    and not record.record.is_damaged
                    and not record.record.is_terminal
                    and record.attempt is None
                ):
                    # A run started before the ledger: its record follows as it did then.
                    self.repo._wal_writer.record_legacy_abandon(
                        product=product,
                        run_id=run_id,
                        reason=reason_text,
                        found=record,
                        attempt=view.attempt,
                    )
                elif winner is not None and winner.state is not None:
                    rewrite_attempt_record(
                        fs,
                        run_meta,
                        run_id=run_id,
                        attempt=view.attempt,
                        change=attempt_record_change(
                            winner.state,
                            ledger_number=None
                            if settled.outcome is AbandonOutcome.ABANDONED
                            else winner.n,
                            error=reason_text
                            if settled.outcome is AbandonOutcome.ABANDONED
                            else None,
                        ),
                    )
                after_abandon(ledger, settled)
                abandoned = abandoned or settled.outcome is AbandonOutcome.ABANDONED
            # A run whose listing holds a marker that is no tombstone, not done and not ended by
            # this sweep has a live attempt. The listing is the one the sweep already holds.
            live_elsewhere = (
                abandoned
                and not ended_before
                and any(
                    not view.tomb
                    and not (view.document or {}).get("done")
                    and view.attempt not in ended_attempts
                    for view in markers
                )
            )
            ends_run = abandoned and not ended_before and not live_elsewhere
            if damaged:
                result.skipped_damaged.append(run_id)
                if ends_run:
                    result.abandoned.append(run_id)
                continue
            if renewed:
                # A live attempt of the run renewed its marker: its claims and markers stay.
                result.skipped_fresh.append(run_id)
                if ends_run:
                    result.abandoned.append(run_id)
                continue
            if ends_run:
                result.abandoned.append(run_id)
            elif live_elsewhere:
                result.skipped_fresh.append(run_id)
            else:
                result.skipped_already_terminal.append(run_id)
            settled_runs.append((run_id, stale))
        listed = claims
        removed: set[str] = set()
        if settled_runs:
            # Listed after every tombstone of this sweep: a claim taken later finds its
            # attempt's tombstone at acquisition and is released (`acquire_claim`).
            listed = self._list_claims_to_release(
                product=product,
                recovery=lambda: "The runs are abandoned; run the sweep again to remove markers.",
            )
            for run_id, stale in settled_runs:
                released, kept = self._retire_attempt_claims(product, run_id, listed, dry_run=False)
                result.released_claims += released
                result.skipped_claims += kept
                if kept:
                    continue
                if all(self._remove_swept_marker(fs, view) for view in stale):
                    removed.add(run_id)
                elif run_id not in result.skipped_fresh:
                    result.skipped_fresh.append(run_id)
        ended = set(result.previewed) if dry_run else removed
        self._release_ended_run_claims(
            product=product,
            result=result,
            claims=listed,
            live=set(by_run) - ended,
            ended=ended,
            dry_run=dry_run,
        )
        result.released_claims.sort()
        result.skipped_claims.sort()
        return result

    def _release_ended_run_claims(
        self,
        *,
        product: str,
        result: AbandonSweepResult,
        claims: list[ClaimInfo],
        live: set[str],
        ended: set[str],
        dry_run: bool,
    ) -> None:
        """Release the stale claims the sweep has not judged whose owner is one terminal run.

        As the sweep did before the ledger: a claim whose owner resolves to one recorded run
        that is terminal goes when it is still stale on a re-read; an owner that also names
        another recorded run lands in `skipped_claims`. A run in `live` still holds a marker,
        so a claim only it may own is never resolved or released here. `ended` holds the runs
        this sweep ended, or in a dry run would end. Adds to the claim fields of `result`.
        """
        judged = set(result.released_claims) | set(result.skipped_claims)
        rest = [claim for claim in claims if claim.domain not in judged]
        if not rest:
            return
        found = AbandonSweepResult()
        self._release_sweep_claims(
            product=product,
            result=found,
            claims=rest,
            unfinished=live,
            ended=ended,
            dry_run=dry_run,
        )
        result.released_claims += found.released_claims
        result.skipped_claims += found.skipped_claims

    def _retire_attempt_claims(
        self, product: str, run_id: str, claims: list[ClaimInfo], *, dry_run: bool
    ) -> tuple[list[str], list[str]]:
        """Retire the stale claims whose owner resolves to `run_id` alone; return released and kept.

        A fresh claim, one that changed since the listing and one of an ambiguous owner is kept.
        """
        owned = [
            claim
            for claim in claims
            if claim.owner_id == run_id or claim.owner_id.startswith(f"{run_id}:")
        ]
        if not owned:
            return [], []

        def decide(owner: ClaimOwner) -> Literal["release", "skip"]:
            return "release" if owner.run is not None and owner.run.run_id == run_id else "skip"

        released, kept = self._release_claims(
            product=product, claims=owned, decide=decide, stale_only=True, dry_run=dry_run
        )
        return released, kept

    def _remove_swept_marker(self, fs: StorageFilesystemFull, view: MarkerView) -> bool:
        """Remove a marker the sweep tombstoned while its `hb` is still the stale one it saw.

        The delete compares against the version read here, so a marker that changed after
        that read stays. Returns whether the marker is gone.
        """
        found = read_marker(fs, view.uri)
        if found is None:
            return True
        document, validator = found
        current = MarkerView(view.run_id, view.attempt, view.uri, document, validator)
        if not current.tomb or current.heartbeat != view.heartbeat or not current.stale():
            return False
        from firecube.core.filesystem.protocol import CompareDelete, PreconditionFailed

        if CompareDelete in fs.capabilities():
            try:
                cast(CompareDelete, fs).compare_delete(view.uri, validator)
            except PreconditionFailed:
                return False
            except FileNotFoundError:
                return True
            return True
        with contextlib.suppress(FileNotFoundError):
            fs.rm(view.uri, recursive=False)
        return True

    def _holds_fresh_exclusive_claim(
        self, *, product: str, run_id: str, listed: ClaimInfo | None, reread: bool
    ) -> bool:
        """Tell whether `run_id` holds the exclusive maintenance claim `listed`, still fresh.

        Returns False when the listing shows no exclusive claim of `run_id`. A fresh listed claim
        returns True. With `reread`, a listed claim that looks stale is read again by path.
        The re-read returns True when `run_id` still holds the claim and it is fresh or its
        heartbeat moved. Raises ControlPlaneCorruptionError on a malformed claim file.
        """
        if listed is None or listed.owner_id != run_id:
            return False
        if not listed.stale:
            return True
        if not reread:
            return False
        current = self.repo.read_claim_by_domain(product=product, domain=listed.domain)
        return (
            current is not None
            and current.owner_id == run_id
            and (current.last_heartbeat_at != listed.last_heartbeat_at or not current.stale)
        )

    def _release_sweep_claims(
        self,
        *,
        product: str,
        result: AbandonSweepResult,
        claims: list[ClaimInfo],
        unfinished: set[str],
        ended: set[str],
        dry_run: bool,
    ) -> AbandonSweepResult:
        """Release a sweep's stale claims whose owner resolves to one ended run alone.

        `unfinished` holds the runs the sweep found started or damaged, and `ended` the ones it
        abandoned or, in a dry run, would abandon. Resolves only owners with a candidate in
        `ended`, or with a candidate outside `unfinished` whose first path component is a listed
        run directory. One listing of `runs/`, taken only when a claim has a candidate in
        neither set, tells them apart, so an owner of live runs or of no run costs no read.
        A committed sweep trusts the resolved run status; a dry run also counts `ended` runs
        as terminal. Fills the claim fields of `result` and returns it.
        """
        owner_candidates = [(claim, _owner_candidates(claim.owner_id)) for claim in claims]
        run_ids: set[str] = set()
        if any(
            c not in unfinished and c not in ended
            for _claim, cands in owner_candidates
            for c in cands
        ):
            run_ids = self.repo.list_run_ids(product=product)
        candidates = [
            claim
            for claim, cands in owner_candidates
            if any(
                c in ended or (c.split("/", 1)[0] in run_ids and c not in unfinished) for c in cands
            )
        ]

        def has_ended(run: RunInfo) -> bool:
            return run.is_terminal or (dry_run and run.run_id in ended)

        def decide(owner: ClaimOwner) -> Literal["release", "skip"] | None:
            if owner.run is not None:
                return "release" if has_ended(owner.run) else None
            return "skip" if any(has_ended(run) for run in owner.runs) else None

        result.released_claims, result.skipped_claims = self._release_claims(
            product=product, claims=candidates, decide=decide, stale_only=True, dry_run=dry_run
        )
        return result

    # ------------------------------------------------------------------
    # Slot-index model: control-plane authoritative record + attrs mirror.
    # ------------------------------------------------------------------

    def get_slot_index_model(self, *, product: str) -> SlotIndexModelRecord | None:
        """Read the stored slot-index model record, or ``None`` if absent.

        Returns ``None`` when the on-disk ``current.json`` is missing. Other
        I/O errors propagate. ``ManifestError`` propagates on corruption (the
        on-disk record's identity-hash cross-check is enforced by
        `SlotIndexModelRecord.from_json_bytes`).
        """
        control_root_uri = self.repo.get_control_root_uri(product)
        _fs, control_root = self.repo._get_fs(control_root_uri)
        current_json = control_root.join(SLOT_INDEX_DIRNAME).join(SLOT_INDEX_CURRENT_FILENAME)
        try:
            with _fs.open(current_json, "rb") as fh:
                data = fh.read()
        except FileNotFoundError:
            return None
        return SlotIndexModelRecord.from_json_bytes(data)

    def _open_store_for_mirror(self, product: str) -> Any:
        """Build the store behind the zarr root for attribute mirroring.

        Only constructs the store: nothing is read or created here. A missing
        root group is created later, under the mirror's metadata authority.
        """
        from zarr.storage import LocalStore

        from firecube.core.filesystem.store_factory import create_zarr_store
        from firecube.core.uris import is_remote_target, local_path_from_target

        product_root = str(self.get_product_root(product))
        if is_remote_target(product_root):
            storage_config = self.storage_config
            if storage_config is None:
                raise RuntimeError(
                    "storage_config is required to open the remote zarr root for attr mirroring"
                )
            handle = create_zarr_store(uri=product_root, storage_config=storage_config, mode="a")
            return handle.store
        return LocalStore(str(local_path_from_target(product_root)))

    @contextlib.contextmanager
    def _holding(self, domain: WriteDomain, owner_id: str) -> Generator[None, None, None]:
        """Name the claim the calling winner holds, for the root mirrors inside it.

        Only a winner, inside its ``with acquire_claim(...)`` block, enters this.
        The mirrors read it to build their authority; code outside it (the
        Row-1 losers) sees nothing and mirrors under a process-local authority.
        """
        token = _HELD_CLAIM.set(HeldClaim(domain_id=domain.identifier, owner_id=owner_id))
        try:
            yield
        finally:
            _HELD_CLAIM.reset(token)

    def _write_root_mirror(self, product: str, category: str, attrs: Mapping[str, Any]) -> None:
        """Write *attrs* to the zarr root through a metadata authority.

        The authority adopts the ``<category>:current`` claim when the caller is
        a winner holding it (see `_holding`); otherwise it is PROCESS_LOCAL (no claim is held).
        """
        store = self._open_store_for_mirror(product)
        scope = MetadataScope(
            _store_identity(str(self.get_product_root(product)), store),
            backing=store,
        )
        held = _HELD_CLAIM.get()
        expected = WriteDomain(product=product, category=category, name="current").identifier
        authority_cm = (
            adopt_held_claim(scope, held)
            if held is not None and held.domain_id == expected
            else hold_authority(scope, claim=None)
        )
        with authority_cm as authority:
            ensure_group(authority, store, "")
            set_attributes(authority, store, "", attrs)

    def _mirror_resolved_index_attrs(self, product: str, record: ResolvedIndexRecord) -> None:
        """Write the resolved-index attrs to the zarr root group.

        Authoritative writer of the reserved resolved-index root attrs;
        bypasses the reserved-root-attrs guard by design (the guard blocks
        external user/plugin code paths only). Called by the winner INSIDE
        the ``resolved_index:current`` claim (Row 1/Row 3 of the precedence
        matrix) and by Row-1 losers OUTSIDE the claim (backward-compatible
        re-mirror for pre-attrs-mirror cubes). Both call sites write the
        same value deterministically from the CP record, so concurrent
        invocations converge on identical attrs.
        """
        self._write_root_mirror(
            product,
            "resolved_index",
            {
                RESOLVED_INDEX_ATTR: canonical_index_bytes(record.index).decode("utf-8"),
                RESOLVED_INDEX_IDENTITY_HASH_ATTR: record.identity_hash,
            },
        )

    def _read_root_index_attrs_hash(
        self, *, product: str, attr_name: str, label: str
    ) -> str | None:
        import zarr
        from zarr.storage import LocalStore

        from firecube.core.filesystem.store_factory import create_zarr_store
        from firecube.core.uris import is_remote_target, local_path_from_target

        product_root = str(self.get_product_root(product))
        try:
            if is_remote_target(product_root):
                storage_config = self.storage_config
                if storage_config is None:
                    return None
                handle = create_zarr_store(
                    uri=product_root, storage_config=storage_config, mode="r"
                )
                root = zarr.open_group(
                    **handle.zarr_kwargs(), mode="r", zarr_format=3, use_consolidated=False
                )
            else:
                local = local_path_from_target(product_root)
                store = LocalStore(str(local))
                root = zarr.open_group(store=store, mode="r", zarr_format=3, use_consolidated=False)
        except FileNotFoundError:
            return None
        except (PermissionError, OSError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
            log.warning("Failed to read %s hash for %s: %s", label, product, exc, exc_info=True)
            raise

        try:
            value = root.attrs[attr_name]
        except KeyError:
            return None
        if value is None:
            return None
        return str(value)

    def read_resolved_index_attrs_hash(self, *, product: str) -> str | None:
        """Read the resolved-index identity hash mirrored on the product's
        Zarr root attributes, or ``None`` if not present.

        Public read-only query used by the ``firecube zarr index verify`` and
        ``firecube zarr index rebuild`` CLI to detect attrs/on-disk-record drift.

        Args:
            product: Logical product name.

        Returns:
            The identity hash string, or ``None`` if the attribute is absent
            (fresh store, or attrs were cleared after the record was written).
            Transient read/parse failures are logged and re-raised.
        """

        return self._read_root_index_attrs_hash(
            product=product,
            attr_name=RESOLVED_INDEX_IDENTITY_HASH_ATTR,
            label="resolved-index",
        )

    def read_slot_index_attrs_hash(self, *, product: str) -> str | None:
        """Read the legacy slot-index identity hash mirrored on root attrs.

        Public read-only query used by the ``firecube zarr index rebuild`` CLI to
        detect slot-index attrs/on-disk-record drift.

        Returns ``None`` when the zarr root group is missing or does not yet
        carry the reserved attr. Missing stores and absent attrs are treated as
        legitimate fresh-store input. Transient read/parse failures are logged
        and re-raised for the caller.
        """
        return self._read_root_index_attrs_hash(
            product=product,
            attr_name=SLOT_INDEX_MODEL_IDENTITY_HASH_ATTR,
            label="slot-index",
        )

    def _metadata_store(self, product: str) -> tuple[StorageFilesystemFull, StorageUri]:
        """Return the driver and the root of the product, where `.firecube/metadata/` lives."""
        fs, product_root = self.repo._get_fs(self.repo.get_product_root_uri(product))
        return cast(StorageFilesystemFull, fs), product_root

    def _stamp_label(self, product: str) -> None:
        """Gate a control-plane write: read the layout, then stamp label `product` if none is.

        It is the first step of every snapshot, blob, journal, inventory and release write:
        a store written before the ledger is upgraded first. A store recording another label
        is refused.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not write.
            ProductLabelMismatchError: The store records another label; nothing is written.
            ProductLabelConflictError: The records of an unstamped store name several labels.
        """
        self.repo.open_for_writing(product)
        self.repo._ensure_bound()
        assert self.repo._resolver is not None
        control_path, _control_uri = self.repo._resolver(product)
        stamp_product_label(cast(StorageFilesystemFull, self.repo._fs), control_path, product)

    def take_snapshot(
        self,
        product: str,
        *,
        run_id: str | None,
        trigger: str,
        consistency: SnapshotConsistency,
        inventory: bool = False,
    ) -> SnapshotRecord:
        """Capture every metadata document of the product and publish the record as the latest.

        An `observation` takes `run_id=None`. A `coherent` snapshot reads the exclusive
        maintenance claim before and after the capture; `run_id` must own it.

        True `inventory` also takes a digest inventory, as `take_digest_inventory` does,
        inside the same claim checks. It writes the inventory and names its id in the record.

        Raises:
            ValueError: `run_id` does not fit `consistency`, or `trigger` is empty.
            ManifestError: A coherent snapshot's claim is absent, unreadable or owned by
                another run. Or the inventory refuses a listed key or a missing object,
                or a metadata document changed while it was taken. Once the stamp is
                written, a refusal leaves the product label stamp and any layout-upgrade
                writes. An observation stamps first; a coherent snapshot stamps once its
                first claim check passes. A refused stamp, such as an unreadable run
                record, leaves nothing.
            ControlPlaneCorruptionError: `refs/latest.json` does not parse. At the start of
                the take, only the stamp and any layout-upgrade writes are left. At
                publication, they and the blobs, the manifest, the snapshot record and,
                when `inventory` is true and written, the inventory are left; the ref is kept.
            ProductLabelMismatchError: The store records another label. Nothing is written.
        """
        from firecube.core.controlplane import metadata_snapshots

        def verify_holder() -> None:
            refusal = exclusive_maintenance_holder_refusal(
                manager=self,
                product=product,
                operation="coherent metadata snapshot",
                holder_run_id=str(run_id),
            )
            if refusal is not None:
                raise ManifestError(refusal)
            # The holder check has refused another label; an unstamped store gets the stamp.
            self._stamp_label(product)

        if consistency != metadata_snapshots.CONSISTENCY_COHERENT:
            self._stamp_label(product)
        fs, product_root = self._metadata_store(product)
        return metadata_snapshots.take_snapshot(
            fs,
            product_root,
            run_id=run_id,
            trigger=trigger,
            consistency=consistency,
            verify_holder=verify_holder,
            take_inventory=partial(self.take_digest_inventory, product) if inventory else None,
            write_inventory=partial(self.write_inventory, product) if inventory else None,
        )

    def list_snapshots(self, product: str) -> list[SnapshotRecord]:
        """Return every metadata snapshot record of the product, oldest first."""
        from firecube.core.controlplane import metadata_snapshots

        fs, product_root = self._metadata_store(product)
        return metadata_snapshots.list_records(fs, metadata_snapshots.metadata_root(product_root))

    def read_snapshot(self, product: str, snapshot_id: str) -> Snapshot:
        """Return a snapshot record and its manifest; `latest` names the newest.

        Raises:
            ManifestError: The id is malformed or names no snapshot.
            ControlPlaneCorruptionError: A stored file does not match its id or does not parse.
        """
        from firecube.core.controlplane import metadata_snapshots

        fs, product_root = self._metadata_store(product)
        root = metadata_snapshots.metadata_root(product_root)
        return metadata_snapshots.read_snapshot(fs, root, snapshot_id)

    def diff_snapshots(self, product: str, before: str, after: str) -> SnapshotDiff:
        """Diff two snapshots of the product by path and, for changed nodes, by parsed facets.

        Each id is a record id or `latest`.

        Raises:
            ManifestError: An id is malformed or names no snapshot.
            ControlPlaneCorruptionError: A stored file does not match its id or does not parse.
        """
        from firecube.core.controlplane import metadata_snapshots

        fs, product_root = self._metadata_store(product)
        root = metadata_snapshots.metadata_root(product_root)
        return metadata_snapshots.diff_snapshots(
            metadata_snapshots.read_snapshot(fs, root, before),
            metadata_snapshots.read_snapshot(fs, root, after),
            lambda blob_id: metadata_snapshots.read_blob(fs, root, blob_id),
        )

    def write_metadata_blob(self, product: str, data: bytes) -> str:
        """Store `data` under `.firecube/metadata/blobs/` unless it exists; return its sha256 hex.

        An existing blob is never rewritten.

        Raises:
            ProductLabelMismatchError: The store records another label. Nothing is written.
        """
        from firecube.core.controlplane import metadata_snapshots

        self._stamp_label(product)
        fs, product_root = self._metadata_store(product)
        return metadata_snapshots.write_blob(
            fs, metadata_snapshots.metadata_root(product_root), data
        )

    def read_metadata_blob(self, product: str, blob_id: str) -> bytes:
        """Return the bytes of the blob whose sha256 hex is `blob_id`.

        Raises:
            ManifestError: `blob_id` is not 64 lowercase hex digits.
            ControlPlaneCorruptionError: The blob is missing or its bytes do not match the id.
        """
        from firecube.core.controlplane import metadata_snapshots

        fs, product_root = self._metadata_store(product)
        root = metadata_snapshots.metadata_root(product_root)
        return metadata_snapshots.read_blob(fs, root, blob_id)

    def enumerate_metadata_documents(self, product: str) -> list[MetadataDocument]:
        """Read the product's metadata documents live, as a snapshot captures them, sorted by path.

        The read writes nothing and takes no claim.
        """
        from firecube.core.controlplane import metadata_snapshots
        from firecube.core.zarr.metadata_documents import enumerate_metadata_documents

        fs, product_root = self._metadata_store(product)
        return metadata_snapshots.captured_documents(enumerate_metadata_documents(fs, product_root))

    def _run_journal_uri(self, product: str, run_id: str) -> StorageUri:
        self.repo._ensure_bound()
        assert self.repo._resolver is not None
        run_dir, _run_uri = run_dir_for(self.repo._resolver, product, run_id)
        return run_dir.join(RUN_JOURNAL_FILENAME)

    def write_run_journal(self, product: str, run_id: str, data: bytes) -> None:
        """Create `.firecube/runs/<run_id>/plan.json` with `data` once.

        A journal that already holds the same bytes is kept.

        Raises:
            ValueError: `run_id` is not a single path segment.
            ManifestError: The journal exists with other bytes; nothing is written.
            ProductLabelMismatchError: The store records another label. Nothing is written.
        """
        uri = self._run_journal_uri(product, run_id)
        self._stamp_label(product)
        fs = cast(StorageFilesystemFull, self.repo._fs)
        with contextlib.suppress(Exception):
            fs.makedirs(uri.parent(), exist_ok=True)
        try:
            fs.atomic_writer.write_atomic(uri, data)
        except FileExistsError:
            if fs.read_bytes(uri) != data:
                raise ManifestError(
                    f"run journal {uri.to_str()} already exists with other content"
                ) from None

    def find_run_journal(self, *, product: str, run_id: str) -> bytes | None:
        """Return the bytes of `.firecube/runs/<run_id>/plan.json`, or `None` when the run has none.

        Raises:
            ValueError: `run_id` is not a single path segment.
        """
        uri = self._run_journal_uri(product, run_id)
        fs = cast(StorageFilesystemFull, self.repo._fs)
        try:
            return fs.read_bytes(uri)
        except FileNotFoundError:
            return None

    def _list_run_journals(self, product: str, *, prefix: str) -> list[str]:
        """Return the ids starting with `prefix` of runs that hold a journal, from a fresh listing.

        A journal written before its run's start was recorded is listed too. A failed
        listing of `runs/` raises; an absent `runs/` lists none.
        """
        from firecube.core.controlplane._wal_reader import WalReader

        self.repo._ensure_bound()
        assert self.repo._resolver is not None
        control_path, _control_uri = self.repo._resolver(product)
        runs_dir = control_path.join(RUNS_DIRNAME)
        fs = cast(Any, self.repo._fs)
        try:
            listed = fs.ls(runs_dir, detail=False, refresh=True)
        except FileNotFoundError:
            return []
        run_ids = (
            WalReader._run_id_from_dir(WalReader._entry_to_uri(item, runs_dir), runs_dir)
            for item in listed
        )
        return sorted(
            run_id
            for run_id in run_ids
            if run_id.startswith(prefix) and fs.exists(runs_dir.join(run_id, RUN_JOURNAL_FILENAME))
        )

    def _scan_runs(self, *, product: str) -> tuple[list[RunInfo], list[tuple[str, str]]]:
        """Read every run of the product from fresh listings, for an admission that fails closed.

        A failed `runs/` listing raises. Returns the readable runs and `(run_id, error)`
        for each run that cannot be read. A full-history primitive, for deferred callers only.
        """
        return self.repo.scan_runs(product=product)

    def _journaled(
        self,
        product: str,
        prefix: str,
        *,
        refuse_prefix: bool,
        scan: tuple[list[RunInfo], list[tuple[str, str]]] | None = None,
    ) -> tuple[list[str], dict[str, RunInfo]]:
        """Return the ids under `prefix` that hold a journal, by id, and their recorded runs.

        Without `refuse_prefix` and without journals, no run is read. `scan` reuses a
        `_scan_runs` answer.

        Raises:
            JournaledRunsUnreadableError: A journaled run cannot be read or is damaged; with
                `refuse_prefix`, also any run under `prefix` that cannot be read.
        """
        journaled = self._list_run_journals(product, prefix=prefix)
        if not journaled and not refuse_prefix:
            return [], {}
        runs, unreadable = self.repo.scan_runs(product=product) if scan is None else scan
        ids = set(journaled)
        broken = [
            (run_id, error)
            for run_id, error in unreadable
            if (run_id.startswith(prefix) if refuse_prefix else run_id in ids)
        ]
        broken += [
            (run.run_id, describe_damage(run.error))
            for run in runs
            if run.is_damaged and run.run_id in ids
        ]
        if broken:
            listed = ", ".join(f"{run_id} ({why})" for run_id, why in sorted(broken))
            raise JournaledRunsUnreadableError(
                f"journaled runs of product {product} cannot be read: {listed}", runs=broken
            )
        return journaled, {run.run_id: run for run in runs if run.run_id in ids}

    def _completed_journals(
        self,
        product: str,
        prefix: str,
        *,
        refuse_prefix: bool,
        scan: tuple[list[RunInfo], list[tuple[str, str]]] | None = None,
    ) -> list[tuple[RunInfo, bytes]]:
        """Return each completed run under `prefix` with its journal's bytes, by run id.

        Raises:
            JournaledRunsUnreadableError: As `_journaled` raises.
        """
        journaled, recorded = self._journaled(
            product, prefix, refuse_prefix=refuse_prefix, scan=scan
        )
        found: list[tuple[RunInfo, bytes]] = []
        for run_id in journaled:
            run = recorded.get(run_id)
            if run is None or run.status != RunState.COMPLETE:
                continue
            data = self.find_run_journal(product=product, run_id=run_id)
            if data is not None:
                found.append((run, data))
        return found

    def latest_key_writes(
        self, *, product: str, keys: Iterable[str | tuple[str, str]]
    ) -> dict[tuple[str, str], KeyWrite | None]:
        """Return, per `(node_path, key)`, the last write that a completed run's journal records.

        Completed metadata revision and snapshot restore runs count; others never do. The
        latest `(started_at, run_id)` wins. A plain string names a key of the root node.

        Raises:
            JournaledRunsUnreadableError: A revision run, or a journaled restore run, cannot
                be read, or a journaled one is damaged.
            RunJournalUnreadableError: A completed run's journal or its keys cannot be read.
        """
        wanted = [("", key) if isinstance(key, str) else (key[0], key[1]) for key in keys]
        latest: dict[tuple[str, str], KeyWrite] = {}

        def write(run: RunInfo, key: tuple[str, str], digest: str, *, restore: bool) -> None:
            current = latest.get(key)
            if current is None or (current.started_at, current.run_id) < (
                run.started_at,
                run.run_id,
            ):
                latest[key] = KeyWrite(
                    run_id=run.run_id, started_at=run.started_at, digest=digest, restore=restore
                )

        scan = self.repo.scan_runs(product=product)
        for run, data in self._completed_journals(
            product, METADATA_REVISION_RUN_PREFIX, refuse_prefix=True, scan=scan
        ):
            for node_path, key, digest in _revision_writes(run.run_id, data):
                write(run, (node_path, key), digest, restore=False)
        for run, data in self._completed_journals(
            product, SNAPSHOT_RESTORE_RUN_PREFIX, refuse_prefix=False, scan=scan
        ):
            for key, digest in _restore_writes(run.run_id, data).items():
                write(run, key, digest, restore=True)
        return {key: latest.get(key) for key in wanted}

    def interrupted_restore_writes(self, *, product: str) -> dict[tuple[str, str], str]:
        """Return `(node_path, key)` to the digest an interrupted restore journaled, none since.

        A failed or abandoned snapshot restore may have written its keys. A key counts when
        no completed restore that started later journaled it. Revision runs are not read.

        Raises:
            JournaledRunsUnreadableError: A journaled restore run cannot be read or is damaged.
            RunJournalUnreadableError: A read restore journal or its keys cannot be read.
        """
        journaled, recorded = self._journaled(
            product, SNAPSHOT_RESTORE_RUN_PREFIX, refuse_prefix=False
        )
        interrupted = {RunState.FAILED, RunState.ABANDONED}
        latest: dict[tuple[str, str], tuple[tuple[float, str], str, bool]] = {}
        for run_id in journaled:
            run = recorded.get(run_id)
            if run is None or (run.status != RunState.COMPLETE and run.status not in interrupted):
                continue
            data = self.find_run_journal(product=product, run_id=run_id)
            if data is None:
                continue
            order = (run.started_at, run_id)
            for key, digest in _restore_writes(run_id, data).items():
                if key not in latest or latest[key][0] < order:
                    latest[key] = (order, digest, run.status in interrupted)
        return {key: digest for key, (_order, digest, open_) in latest.items() if open_}

    def owner_of_inventory(self, *, product: str, inventory_id: str) -> str | None:
        """Return the completed archive create run whose journal names `inventory_id`.

        Every completed archive create run's journal is read and checked first. Returns
        `None` when none names the inventory.

        Raises:
            JournaledRunsUnreadableError: A journaled archive run cannot be read or is damaged.
            RunJournalUnreadableError: A completed archive run's journal does not parse or
                is not an archive record.
            ControlPlaneCorruptionError: Two completed archive runs name the inventory.
        """
        owners: list[str] = []
        for run, data in self._completed_journals(
            product, ARCHIVE_CREATE_RUN_PREFIX, refuse_prefix=False
        ):
            try:
                journal = json.loads(data)
            except ValueError as exc:
                raise RunJournalUnreadableError(
                    f"the journal of archive run {run.run_id} does not parse: {exc}",
                    run_id=run.run_id,
                ) from exc
            if not isinstance(journal, dict) or journal.get("kind") != ARCHIVE_CREATE_JOURNAL_KIND:
                raise RunJournalUnreadableError(
                    f"the journal of archive run {run.run_id} is not an archive record",
                    run_id=run.run_id,
                )
            if journal.get("inventory") == inventory_id:
                owners.append(run.run_id)
        if len(owners) > 1:
            described = ", ".join(f"archive run {run_id}" for run_id in owners)
            raise ControlPlaneCorruptionError(
                f"{described} each record an archive of the inventory {inventory_id}"
            )
        return owners[0] if owners else None

    @contextlib.contextmanager
    def history_read_scope(self) -> Generator[None, None, None]:
        """Read each product's run entries and ledger head once inside the block, then drop them.

        Every question asked inside the block answers at that one head. A nested block keeps
        its own cache and restores the outer one on exit.
        """
        with self.repo.run_entries_cache_scope():
            yield

    def unfinished_runs(self, *, product: str, upgrade: bool = False) -> UnfinishedRuns:
        """Return the started and damaged runs, and the runs storage could not read.

        The one question "is any run unfinished or damaged?". A marked store answers from
        `.firecube/active/`; any other store, or a failed listing, from the full scan. A writer
        passes `upgrade=True`, which marks an unmarked store; a dry run passes False. A full
        scan that cannot list `runs/` raises the driver's error.
        """
        runs, unreadable = self.repo.unfinished_runs(product=product, upgrade=upgrade)
        return UnfinishedRuns(runs=tuple(runs), unreadable=tuple(unreadable))

    def marked_attempt(self, *, product: str, run_id: str) -> MarkedAttempt | None:
        """Return the terminal entry of a run whose attempt marker remains, or None.

        It reads the run's markers and the ledger entries after their `seen`, never the run history.
        """
        return self.repo.marked_attempt(product, run_id)

    def open_for_writing(self, *, product: str) -> None:
        """Read `schema.json` before a command's first write; upgrade a store of the old layout.

        A store written before the ledger is upgraded to it once. Call it before a write that
        no claim or run record precedes.

        Raises:
            LayoutUnknownError: `schema.json` names a layout this version does not write.
        """
        self.repo.open_for_writing(product)

    def has_control_plane(self, product: str) -> bool:
        """Return whether the product has `.firecube/schema.json` or any run, from fresh reads."""
        self.repo._ensure_bound()
        assert self.repo._resolver is not None
        control_path, _control_uri = self.repo._resolver(product)
        fs = cast(StorageFilesystemFull, self.repo._fs)
        if fs.exists(control_path.join(SCHEMA_FILENAME)):
            return True
        runs, unreadable = self.repo.scan_runs(product=product)
        return bool(runs or unreadable)

    def recorded_product_label(self) -> str | None:
        """Return the label the bound product records, or `None` when it records none.

        Reads the label stamp, else the label every run record and held claim names.
        Writes nothing.

        Raises:
            ManifestError: The stamp, a run record or a claim record cannot be read, or the
                stamp is malformed.
            ProductLabelConflictError: The run records and held claims name more than one label.
        """
        fs, product_root = self._metadata_store(self.repo.binding.identity.product_name)
        return recorded_product_label(fs, product_root)

    def labels_left_after_removal(self, product: str, records: Collection[str]) -> set[str]:
        """Return the labels the run records and held claims still name once `records` are removed.

        `records` are URIs; a record at or below one of them counts as removed. Reads only.

        Raises:
            ManifestError: A run or claim record, or its directory, cannot be read.
        """
        fs, product_root = self._metadata_store(product)
        return labels_left_after_removal(fs, product_root.join(CONTROL_DIRNAME), records)

    def _releases_store(self, product: str) -> tuple[StorageFilesystemFull, StorageUri]:
        """Return the driver and the `.firecube/releases/` directory of the product."""
        from firecube.core.controlplane import releases

        fs, product_root = self._metadata_store(product)
        return fs, releases.releases_root(product_root)

    def _require_maintenance_holder(self, product: str, run_id: str, operation: str) -> None:
        refusal = exclusive_maintenance_holder_refusal(
            manager=self, product=product, operation=operation, holder_run_id=run_id
        )
        if refusal is not None:
            raise ManifestError(refusal)

    def _run_entries(self, product: str) -> list[tuple[RunInfo, dict[str, Any]]]:
        """Read every run from fresh listings; refuse when one cannot be read."""
        self.repo._ensure_bound()
        assert self.repo._wal_reader is not None
        entries, unreadable, _pending = self.repo._wal_reader.scan_run_entries(product)
        if unreadable:
            listed = ", ".join(f"{run_id} ({error})" for run_id, error in unreadable)
            raise ManifestError(f"runs of product {product} cannot be read: {listed}")
        return [(self.repo._run_info_from_entry(product, entry), entry) for entry in entries]

    def latest_producer(self, *, product: str) -> RunProducer | None:
        """Return the producer of the latest-started run, of any state, that records one.

        Returns `None` when no run records a producer.

        Raises:
            ManifestError: A run cannot be read.
        """
        from firecube.core.controlplane import releases

        entries = [
            {**entry, "run_id": info.run_id, "started_at": info.started_at}
            for info, entry in self._run_entries(product)
        ]
        found = releases.latest_producer(
            entries, lambda entry: self.repo._read_run_events(product, dict(entry))
        )
        if found is None:
            return None
        _run_id, producer = found
        plugin = producer.get("plugin")
        name = plugin.get("name") if isinstance(plugin, Mapping) else None
        return RunProducer(
            plugin=name if isinstance(name, str) else "", details=MappingProxyType(producer)
        )

    def check_release_version(self, product: str, version: str) -> None:
        """Refuse a version whose record the storage drivers cannot write, list or read.

        It reads no record and writes nothing; run it before a release's first write.

        Raises:
            ReleaseVersionUnstorableError: A driver cannot write, list or read the record.
        """
        from firecube.core.controlplane import releases

        _fs, root = self._releases_store(product)
        releases.check_storable(root, version)

    def create_release(self, product: str, release: StoredRelease) -> None:
        """Write the record of `release` once; publish no ref.

        `release.created_by_run` must hold the exclusive maintenance claim. The record
        must name a coherent snapshot and an inventory the product holds.

        Raises:
            ManifestError: The run does not hold the claim, the snapshot is missing or
                not coherent, or the inventory is missing. Nothing is written.
            ControlPlaneCorruptionError: The snapshot or the inventory does not match its id.
            ReleaseExistsError: A record of the version exists. Nothing is written.
        """
        from firecube.core.controlplane import releases

        self._require_maintenance_holder(product, release.created_by_run, "release create")
        self._stamp_label(product)
        snapshot = self.read_snapshot(product, release.snapshot)
        if snapshot.record.consistency != "coherent":
            raise ManifestError(
                f"snapshot {release.snapshot} is an observation; a release names a coherent "
                "snapshot"
            )
        self.read_inventory(product, release.inventory)
        fs, root = self._releases_store(product)
        existing = releases.find_release(fs, root, release.version)
        if existing is not None:
            raise releases.ReleaseExistsError(
                f"release {release.version!r} exists already and names snapshot "
                f"{existing.snapshot}",
                version=release.version,
                snapshot=existing.snapshot,
            )
        releases.create_record(fs, root, release)

    def publish_current_release(self, product: str, version: str, *, run_id: str) -> None:
        """Publish `.firecube/releases/refs/current.json` naming `version`, replacing it whole.

        `run_id` must hold the exclusive maintenance claim, and a record of `version` must exist.

        Raises:
            ManifestError: `run_id` does not hold the claim. Nothing is written.
            ReleaseNotFoundError: No record of `version` exists. Nothing is written.
        """
        from firecube.core.controlplane import releases

        self._require_maintenance_holder(product, run_id, "release create")
        self._stamp_label(product)
        fs, root = self._releases_store(product)
        if releases.find_release(fs, root, version) is None:
            raise releases.ReleaseNotFoundError(
                f"product {product} has no release {version!r} to make current", version=version
            )
        releases.publish_current(fs, root, version)

    def list_releases(self, product: str) -> list[StoredRelease]:
        """Return every release record of the product, oldest first.

        Raises:
            ControlPlaneCorruptionError: A record does not parse or sits under another version's key.
        """
        from firecube.core.controlplane import releases

        fs, root = self._releases_store(product)
        return releases.list_records(fs, root)

    def find_release(self, product: str, version: str) -> StoredRelease | None:
        """Return the record of release `version`, or `None` when the product has none."""
        from firecube.core.controlplane import releases

        fs, root = self._releases_store(product)
        return releases.find_release(fs, root, version)

    def current_release(self, product: str) -> StoredRelease | None:
        """Return the release that `refs/current.json` names, or `None` when there is none.

        Raises:
            ControlPlaneCorruptionError: The ref does not parse or names a missing record.
        """
        from firecube.core.controlplane import releases

        fs, root = self._releases_store(product)
        version = releases.read_current_version(fs, root)
        if version is None:
            return None
        release = releases.find_release(fs, root, version)
        if release is None:
            raise ControlPlaneCorruptionError(
                f"the current release {version!r} of product {product} has no record"
            )
        return release

    def read_release(self, product: str, version: str) -> StoredRelease:
        """Return the record of release `version`.

        Raises:
            ReleaseNotFoundError: The product has no release `version`.
        """
        from firecube.core.controlplane import releases

        release = self.find_release(product, version)
        if release is None:
            raise releases.ReleaseNotFoundError(
                f"product {product} has no release {version!r}", version=version
            )
        return release

    def verify_release(self, product: str, version: str | None = None) -> ReleaseVerification:
        """Compare the live metadata documents with the snapshot of release `version`.

        `None` names the current release. Only metadata documents are compared, so an
        edit of chunk bytes is not detected.

        Raises:
            ReleaseNotFoundError: No such release, or no current release.
            ControlPlaneCorruptionError: The release's snapshot cannot be read.
        """
        from firecube.core.controlplane import releases

        release = (
            releases.require_current(self.current_release(product), product)
            if version is None
            else self.read_release(product, version)
        )
        snapshot = self.read_snapshot(product, release.snapshot)
        return releases.compare_documents(
            release.version,
            release.snapshot,
            ((entry.path, entry.digest) for entry in snapshot.documents),
            (
                (document.path, document.digest)
                for document in self.enumerate_metadata_documents(product)
            ),
        )

    def take_digest_inventory(
        self, product: str, *, control_plane: bool = True, exclude_run: str | None = None
    ) -> Inventory:
        """List every object of the product with its size and sha256 digest; write nothing.

        `.firecube/claims/` and writer temporaries are left out. Each object is hashed in
        blocks. The listing is not atomic, so the inventory is a coherent cut only while
        no other writer runs. False `control_plane` leaves out every `.firecube/` key unread.
        `exclude_run` leaves out the records of that run, the run taking the inventory.

        Raises:
            ManifestError: A listed object is missing, lies outside the product, or has a
                key the inventory cannot record literally.
        """
        from firecube.core.controlplane import inventories

        fs, product_root = self._metadata_store(product)
        return inventories.build_digest_inventory(
            fs, product_root, control_plane=control_plane, exclude_run=exclude_run
        )

    def write_inventory(self, product: str, inventory: Inventory) -> str:
        """Create `.firecube/releases/inventories/<id>.json` once and return the id, its sha256 hex.

        Raises:
            ControlPlaneCorruptionError: A file with that id holds other bytes; it is kept.
            ProductLabelMismatchError: The store records another label. Nothing is written.
        """
        from firecube.core.controlplane import inventories

        self._stamp_label(product)
        fs, root = self._releases_store(product)
        return inventories.write_inventory(fs, root, inventory)

    def read_inventory(self, product: str, inventory_id: str) -> Inventory:
        """Return the inventory whose sha256 hex is `inventory_id`, after checking its bytes.

        Raises:
            ManifestError: `inventory_id` is malformed or names no inventory.
            ControlPlaneCorruptionError: The file's bytes do not match the id, or it does not parse.
        """
        from firecube.core.controlplane import inventories

        fs, root = self._releases_store(product)
        return inventories.read_inventory(fs, root, inventory_id)


def _chunk_bounds(chunks: range, chunk_size: int) -> tuple[int, int]:
    """Return the half-open slot range that the coordinate chunks `chunks` cover."""
    return (chunks.start * chunk_size, chunks.stop * chunk_size)


def _abandon_operation(product_uri: str, run_id: str) -> Operation:
    """Name the abandon of one run, its reason left as a placeholder; the CLI prints the confirmation."""
    return Operation(
        "abandon_run",
        target=product_uri,
        run_id=run_id,
        reason=Placeholder('"<reason>"'),
        yes_i_really_mean_it=True,
    )


def _clear_operation(product_uri: str, domain_id: str, *, force: bool) -> Operation:
    """Name the clear of one claim domain; pass `force=True` for a claim that is not stale."""
    return Operation("clear_claim", target=product_uri, domain_id=domain_id, force=force)


def maintenance_refusal_message(
    *,
    manager: ChunkManager,
    product: str,
    operation: str,
    detail: str,
    claims: Sequence[ClaimInfo],
) -> Message:
    """Return the message that refuses a maintenance operation, with its recovery operations.

    Name each blocking claim and its owner, the clear operation for it (forced when the
    claim is fresh) and, when its owner resolves to exactly one recorded run, the abandon
    operation. Read errors drop the owner line and the abandon, never the clear.
    """
    refusal = "Cannot run {operation} for product {product}: {detail}."
    facts: dict[str, object] = {"operation": operation, "product": product, "detail": detail}
    if not claims:
        return Message(refusal, **facts)
    try:
        product_uri = manager.get_product_root(product)
    except Exception as exc:
        return Message(
            refusal + " The product root could not be resolved: {error}.", **facts, error=str(exc)
        )
    lines: list[str] = [Message(refusal, **facts, product_uri=product_uri)]
    owner_runs: dict[str, Any] = {}
    for claim in claims:
        if claim.owner_id not in owner_runs:
            try:
                owner_runs[claim.owner_id] = manager._resolve_claim_owner(
                    product=product, owner_id=claim.owner_id
                ).run
            except Exception:
                owner_runs[claim.owner_id] = None
        run = owner_runs[claim.owner_id]
        abandon: str = ""
        if run is not None:
            abandon = Message(
                "\nor abandon run {run_id} (status: {status}), which releases the claims "
                "it alone owns:\n  {abandon}",
                run_id=run.run_id,
                status=run.status,
                abandon=_abandon_operation(product_uri, run.run_id),
            )
        lines.append(
            Message(
                "\nIf no process of {claim_owner} is running, clear the claim {claim_domain}:"
                "\n  {clear}{abandon}",
                claim_owner=claim.owner_id,
                claim_domain=claim.domain,
                clear=_clear_operation(product_uri, claim.domain, force=not claim.stale),
                abandon=abandon,
            )
        )
    return Message.join("", lines)


def admission_refusal_message(
    *,
    manager: ChunkManager,
    product: str,
    operation: str,
    claims: Sequence[ClaimInfo],
    found: BlockingRuns,
) -> Message:
    """Name each blocking claim and run, with the clear, abandon or sweep that removes it.

    A marked run that is abandoned, ended or stale names the stale sweep: an abandon leaves
    the marker, and only the sweep removes it.
    """
    from firecube.core.controlplane.repo import abandon_hint, abandon_needs_confirmation

    runs, unread = found.runs, found.unreadable
    details: list[str] = []
    if claims:
        named = ", ".join(f"{claim.domain} (owner={claim.owner_id})" for claim in claims)
        details.append(f"active write claim(s) exist: {named}")
    if runs or unread:
        named = ", ".join(
            [_blocking_run_text(run, tombstoned=run.run_id in found.tombstoned) for run in runs]
            + [f"{run_id} (unreadable: {error})" for run_id, error in unread]
        )
        held = (
            "run(s) hold an attempt marker"
            if found.marked
            else "non-terminal or unreadable run(s) exist"
        )
        details.append(f"{held}: {named}")
    message = maintenance_refusal_message(
        manager=manager,
        product=product,
        operation=operation,
        detail="; ".join(details),
        claims=claims,
    )
    # A claim line names the abandon of the run that owns the claim already. A damaged run with
    # event segments needs the confirmation flag. An abandon leaves an ended, abandoned or stale
    # attempt's marker, so those name the sweep, which skips damaged runs.
    swept = [
        run.run_id
        for run in runs
        if found.marked
        and not run.is_damaged
        and (run.run_id in found.tombstoned or run.is_terminal or run.stale)
    ]
    owners = {claim.owner_id for claim in claims}
    confirm = {run.run_id: abandon_needs_confirmation(run) for run in runs}
    uncovered = [
        run_id
        for run_id in [run.run_id for run in runs] + [run_id for run_id, _ in unread]
        if run_id not in swept
        and not any(owner == run_id or owner.startswith(f"{run_id}:") for owner in owners)
    ]
    try:
        product_uri = manager.get_product_root(product)
    except Exception:
        return message
    lines = [
        abandon_hint(product_uri, run_id, confirm=confirm.get(run_id, False))
        for run_id in uncovered
    ]
    if swept:
        lines.append(_sweep_hint(product_uri, swept))
    return Message.join("", [message, *lines]) if lines else message


def _blocking_run_text(run: RunInfo, *, tombstoned: bool = False) -> str:
    """Name a blocking run with its status, why it is damaged, and whether it is abandoned."""
    if run.is_damaged:
        return f"{run.run_id} (status={run.status}: {describe_damage(run.error)})"
    if tombstoned:
        return f"{run.run_id} (status={run.status}, attempt marker tombstoned)"
    return f"{run.run_id} (status={run.status})"


def _sweep_hint(product_uri: str, run_ids: Sequence[str]) -> Message:
    """Name the stale sweep, which removes the markers of `run_ids` once they are stale."""
    sweep = Operation(
        "abandon_run",
        target=product_uri,
        all_stale=True,
        reason=Placeholder('"<reason>"'),
        yes_i_really_mean_it=True,
    )
    return Message(
        "\nThe attempt marker of run(s) {run_ids} stays until its process exits. If no "
        "process of the run is running, the stale sweep removes the marker once its "
        "heartbeat is {stale_s} s old, after it retires the claims of the attempt:\n  {sweep}",
        run_ids=", ".join(run_ids),
        stale_s=int(ATTEMPT_STALE_S),
        sweep=sweep,
    )


def check_exclusive_maintenance(*, repo: ManifestRepository, product: str, owner_id: str) -> None:
    """Refuse `owner_id` while another owner holds the product's exclusive maintenance claim.

    Reads the one claim file by name. An absent claim, or one that `owner_id` owns, passes.

    Raises:
        ProductUnderMaintenanceError: Another owner holds the claim, or it cannot be read.
        ProductLabelMismatchError: The store records another product label.
        ProductLabelConflictError: The records of an unstamped store name several labels.
    """
    claim = _read_exclusive_claim(repo=repo, product=product, writer=owner_id)
    if claim is None or claim.owner_id == owner_id:
        return
    raise ProductUnderMaintenanceError(
        under_maintenance_message(repo=repo, product=product, writer=owner_id, claim=claim),
        product=product,
        owner_id=claim.owner_id,
        stale=claim.stale,
    )


def require_exclusive_maintenance(*, repo: ManifestRepository, product: str, owner_id: str) -> None:
    """Refuse `owner_id` unless it holds the product's exclusive maintenance claim.

    Reads the one claim file by name. An absent claim, a claim of another domain, another
    owner's claim and an unreadable claim each refuse.

    Raises:
        ProductUnderMaintenanceError: `owner_id` does not hold the claim, or it cannot be read.
        ProductLabelMismatchError: The store records another product label.
        ProductLabelConflictError: The records of an unstamped store name several labels.
    """
    claim = _read_exclusive_claim(repo=repo, product=product, writer=owner_id)
    if is_exclusive_maintenance_holder(claim, product=product, holder_run_id=owner_id):
        return
    if claim is None:
        raise ProductUnderMaintenanceError(
            Message(
                "Product {product} has no exclusive maintenance claim {claim_domain}, so "
                "{writer}, which must hold it, is refused.",
                product=product,
                claim_domain=exclusive_maintenance_domain(product).identifier,
                writer=owner_id,
            ),
            product=product,
            owner_id=None,
            stale=None,
        )
    raise ProductUnderMaintenanceError(
        under_maintenance_message(repo=repo, product=product, writer=owner_id, claim=claim),
        product=product,
        owner_id=claim.owner_id,
        stale=claim.stale,
    )


def _read_exclusive_claim(
    *, repo: ManifestRepository, product: str, writer: str
) -> ClaimInfo | None:
    """Read the product's exclusive maintenance claim by name; refuse `writer` when it is unreadable.

    Raises:
        ProductUnderMaintenanceError: The claim cannot be read.
        ProductLabelMismatchError: The store records another product label.
        ProductLabelConflictError: The records of an unstamped store name several labels.
    """
    domain = exclusive_maintenance_domain(product)
    try:
        return repo.read_claim_by_domain(product=product, domain=domain.identifier)
    except (ProductLabelMismatchError, ProductLabelConflictError):
        raise
    except Exception as exc:
        raise ProductUnderMaintenanceError(
            Message(
                "The exclusive maintenance claim {claim_domain} of product {product} could "
                "not be read, so {writer} is refused: {error}",
                claim_domain=domain.identifier,
                product=product,
                writer=writer,
                error=str(exc),
            ),
            product=product,
            owner_id=None,
            stale=None,
        ) from exc


def is_exclusive_maintenance_holder(
    claim: ClaimInfo | None, *, product: str, holder_run_id: str | None
) -> bool:
    """Return whether `claim` is the product's exclusive maintenance claim and `holder_run_id` owns it.

    A `holder_run_id` of `None` owns nothing, so the result is then `False`.
    """
    return (
        holder_run_id is not None
        and claim is not None
        and claim.domain == exclusive_maintenance_domain(product).identifier
        and claim.owner_id == holder_run_id
    )


def holder_absent_message(*, product: str, operation: str, holder_run_id: str) -> Message:
    """Return the message that refuses a holder's operation when no exclusive claim is present."""
    return Message(
        "Cannot run {operation} for product {product} as holder {holder_run_id}: the product "
        "has no exclusive maintenance claim {claim_domain}.",
        operation=operation,
        product=product,
        holder_run_id=holder_run_id,
        claim_domain=exclusive_maintenance_domain(product).identifier,
    )


def exclusive_maintenance_holder_refusal(
    *, manager: ChunkManager, product: str, operation: str, holder_run_id: str
) -> Message | None:
    """Return why `holder_run_id` does not hold the product's exclusive maintenance claim.

    Reads the one claim file by name. An absent claim, another owner's claim and an
    unreadable claim each refuse. Return `None` when `holder_run_id` owns the claim.

    Raises:
        ProductLabelMismatchError: The store records another product label.
        ProductLabelConflictError: The records of an unstamped store name several labels.
    """
    domain = exclusive_maintenance_domain(product)
    try:
        claim = manager.find_claim(product=product, domain_id=domain.identifier)
    except (ProductLabelMismatchError, ProductLabelConflictError):
        raise
    except Exception as exc:
        return Message(
            "The exclusive maintenance claim {claim_domain} of product {product} could "
            "not be read, so {writer} is refused: {error}",
            claim_domain=domain.identifier,
            product=product,
            writer=holder_run_id,
            error=str(exc),
        )
    if is_exclusive_maintenance_holder(claim, product=product, holder_run_id=holder_run_id):
        return None
    if claim is None:
        return holder_absent_message(
            product=product, operation=operation, holder_run_id=holder_run_id
        )
    return under_maintenance_message(
        repo=manager.repo, product=product, writer=holder_run_id, claim=claim
    )


def under_maintenance_message(
    *, repo: ManifestRepository, product: str, writer: str, claim: ClaimInfo
) -> Message:
    """Return the message that refuses `writer` under another owner's exclusive maintenance claim.

    Name the claim's owner. For a stale claim, add the clear operation and, when the
    owner resolves to exactly one recorded run, the abandon operation. An unresolved
    product root drops both operations; an owner read error drops the abandon.
    """
    facts: dict[str, object] = {
        "product": product,
        "writer": writer,
        "claim_owner": claim.owner_id,
        "claim_domain": claim.domain,
    }
    refusal = Message(
        "Product {product} is under exclusive maintenance by {claim_owner} "
        "(claim {claim_domain}), so {writer} is refused.",
        **facts,
    )
    if not claim.stale:
        return Message(
            "{refusal} Retry when that maintenance has finished.", refusal=refusal, **facts
        )
    stale = Message(
        "{refusal} The claim is stale: no heartbeat for {age}.",
        refusal=refusal,
        age=_format_duration(max(time.time() - claim.last_heartbeat_at, 0.0)),
        **facts,
    )
    try:
        product_uri = repo.get_product_root_uri(product)
    except Exception:
        return stale
    abandon: str = ""
    try:
        run = repo.resolve_claim_owner(product=product, owner_id=claim.owner_id).run
    except Exception:
        run = None
    if run is not None:
        abandon = Message(
            "\nor abandon run {run_id} (status: {status}), which releases the claims it "
            "alone owns:\n  {abandon}",
            run_id=run.run_id,
            status=run.status,
            abandon=_abandon_operation(product_uri, run.run_id),
        )
    return Message(
        "{stale}\nIf no process of {claim_owner} is running, clear the claim:\n  {clear}{abandon}",
        stale=stale,
        clear=_clear_operation(product_uri, claim.domain, force=False),
        abandon=abandon,
        product_uri=product_uri,
        **facts,
    )


def check_legacy_index_record(
    chunk_manager: ChunkManager,
    *,
    product: str,
    plugin_name: str,
) -> None:
    """Raise ``LegacyIndexRecordError`` when only the legacy slot-index record is present.

    Detects legacy cubes whose control plane still
    carries ``.firecube/slot_index/current.json`` but has not yet produced the
    ``.firecube/index/current.json`` resolved-index record. Called at ``DirectZarrIngestor``
    pod startup and by ``firecube zarr preallocate`` BEFORE any
    `ChunkManager.ensure_resolved_index` call so a legacy cube cannot be
    silently overwritten by a fresh resolved-index stamp.

    Presence check only: the legacy payload is never trusted for policy. Fresh
    cubes (both files absent) and already-migrated cubes (new file present)
    pass through without raising.
    """
    if chunk_manager.find_index_record(product=product) is not None:
        return
    control_root_uri = chunk_manager.repo.get_control_root_uri(product)
    fs, control_root_path = chunk_manager.repo._get_fs(control_root_uri)
    current_json = control_root_path.join(SLOT_INDEX_DIRNAME).join(SLOT_INDEX_CURRENT_FILENAME)
    try:
        with fs.open(current_json, "rb"):
            pass
    except FileNotFoundError:
        return
    control_root = chunk_manager.get_control_root(product)
    legacy_path = f"{control_root.rstrip('/')}/{SLOT_INDEX_DIRNAME}/{SLOT_INDEX_CURRENT_FILENAME}"
    product_uri = chunk_manager.get_product_root(product)
    raise LegacyIndexRecordError(
        Message(
            "Legacy index record detected at {legacy_path}. Run `{rebuild}` to migrate.",
            legacy_path=legacy_path,
            rebuild=Operation(
                "rebuild_index", target=product_uri, plugin=plugin_name, product_name=product
            ),
            product=product,
            product_uri=product_uri,
            plugin=plugin_name,
        )
    )
