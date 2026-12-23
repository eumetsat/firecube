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

"""Domain types and constants for the Firecube control plane.

Defines the data structures used throughout the control-plane subsystem:
WriteDomain, ChunkEvent, ClaimInfo, RunInfo, SpanCoverage, SpanInfo,
DeletionPlan, and the build_span_entry factory function.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Any, Final, Literal

from firecube.core.controlplane._run_state import is_damaged_status, is_terminal_status
from firecube.core.errors import ManifestError
from firecube.core.slot_index import SlotAxis, SlotIndexModel

SCHEMA_VERSION = "v2"
RUN_EVENT_SCHEMA_VERSION: Final = "v3"
"""The event-level `schema_version` every run event is written with; v0.1.8 refuses it."""
READABLE_RUN_EVENT_SCHEMA_VERSIONS: Final = frozenset({SCHEMA_VERSION, RUN_EVENT_SCHEMA_VERSION})
"""The event-level `schema_version` values a reader accepts."""
LAYOUT_SCHEMA_VERSION: Final = "v3"
"""The `schema_version` of `schema.json` for the layout `LEDGER_LAYOUT`."""
LEDGER_LAYOUT: Final = "ledger-v1"
"""The `layout` that `schema.json` names for the numbered ledger and its attempt markers."""
CONTROL_DIRNAME = ".firecube"
ACTIVE_DIRNAME = "active"
"""The marker directory of a store written before the ledger; no ledger writer uses it."""
LEDGER_DIRNAME = "ledger"
ATTEMPTS_DIRNAME = "attempts"
CHECKPOINT_DIRNAME: Final = "checkpoint"
"""The directory of the checkpoint of the ledger: its hint, manifests and blocks."""
CHECKPOINT_HINT_FILENAME: Final = "_hint.json"
"""The file inside `CHECKPOINT_DIRNAME` that names the newest checkpoint."""
RUNS_DIRNAME = "runs"
CLAIMS_DIRNAME = "claims"
METADATA_DIRNAME = "metadata"
BLOB_ALGORITHM: Final = "sha256"
RELEASES_DIRNAME = "releases"
INVENTORIES_DIRNAME = "inventories"
SCHEMA_FILENAME = "schema.json"
PRODUCT_LABEL_FILENAME = "product.json"
DEFAULT_RUN_STALE_THRESHOLD_S = 3600
EVENT_RUN_STARTED_WITH_REPLACEMENT = "run_started_with_replacement"
EVENT_REPLACEMENT_COMMITTED = "replacement_committed"
EVENT_MAINTENANCE_STARTED = "maintenance_started"
EVENT_MAINTENANCE_COMPLETED = "maintenance_completed"
EVENT_MAINTENANCE_FAILED = "maintenance_failed"
EVENT_RUN_STARTED = "run_started"
EVENT_RUN_COMPLETED = "run_completed"
EVENT_RUN_FAILED = "run_failed"
EVENT_RUN_ABANDONED = "run_abandoned"
EVENT_SPAN_COMMITTED = "span_committed"
EVENT_SPAN_FAILED = "span_failed"
EVENT_SPAN_NOOP = "span_noop"
EVENT_RECORD_REPLACED = "record_replaced"
EVENT_RECORD_UPSERT = "record_upsert"
EVENT_SCHEMA_VERIFICATION = "schema_verification"
SLOT_INDEX_DIRNAME = "slot_index"
SLOT_INDEX_CURRENT_FILENAME = "current.json"
EVENT_SLOT_INDEX_MODEL_RECORDED = "slot_index_model_recorded"
EVENT_SLOT_INDEX_MODEL_VERIFIED = "slot_index_model_verified"
EVENT_INDEX_ENSURED = "index_ensured"
EVENT_CONSOLIDATED_TIME_COORD = "consolidated_time_coord"
TIME_COORD_CONSOLIDATION_RUN_ID = "time-coord-consolidation"
INDEX_ENSURED_OUTCOME_CREATED = "created"
INDEX_ENSURED_OUTCOME_MATCHED_EXISTING = "matched_existing"
INDEX_ENSURED_OUTCOME_CONFLICT_REFUSED = "conflict_refused"
INDEX_ENSURED_OUTCOME_REBUILT = "rebuilt"
INDEX_ENSURED_OUTCOMES = frozenset(
    {
        INDEX_ENSURED_OUTCOME_CREATED,
        INDEX_ENSURED_OUTCOME_MATCHED_EXISTING,
        INDEX_ENSURED_OUTCOME_CONFLICT_REFUSED,
        INDEX_ENSURED_OUTCOME_REBUILT,
    }
)

STATE_DELETED_BY_FIRECUBE: Final[int] = 2


# NOTE: legacy slot-index attrs live in core/slot_index.py alongside SlotIndexModel; resolved-index attrs live here alongside ResolvedIndexRecord. Both follow the pattern "co-locate reserved attr constants with the type that uses them".
INDEX_DIRNAME = "index"
INDEX_CURRENT_FILENAME = "current.json"
RESOLVED_INDEX_ATTR = "firecube_resolved_index"
RESOLVED_INDEX_IDENTITY_HASH_ATTR = "firecube_resolved_index_identity_hash"
# Root attrs that only the maintenance executors write: the last modifier and the current release.
LAST_MODIFIER_ATTR = "firecube_last_modifier"
RELEASE_ATTR = "firecube_release"

MAINTENANCE_OP_DELETE = "delete"
MAINTENANCE_OP_SCRUB = "scrub"
MAINTENANCE_OP_ARCHIVE_RESTORE = "archive_restore"
MAINTENANCE_OP_ARCHIVE_CREATE = "archive_create"
MAINTENANCE_OP_ZARR_METADATA_REVISION = "zarr_metadata_revision"
MAINTENANCE_OP_ZARR_UPGRADE = "zarr_upgrade"
MAINTENANCE_OP_ZARR_RECHUNK = "zarr_rechunk"
MAINTENANCE_OP_ADOPT = "adopt"
MAINTENANCE_OP_RELEASE_CREATE = "release_create"
MAINTENANCE_OP_ZARR_METADATA_CONSOLIDATE = "zarr_metadata_consolidate"
MAINTENANCE_OP_SNAPSHOT_RESTORE = "snapshot_restore"
MAINTENANCE_OPS = frozenset(
    {
        MAINTENANCE_OP_DELETE,
        MAINTENANCE_OP_SCRUB,
        MAINTENANCE_OP_ARCHIVE_RESTORE,
        MAINTENANCE_OP_ARCHIVE_CREATE,
        MAINTENANCE_OP_ZARR_METADATA_REVISION,
        MAINTENANCE_OP_ZARR_UPGRADE,
        MAINTENANCE_OP_ZARR_RECHUNK,
        MAINTENANCE_OP_ADOPT,
        MAINTENANCE_OP_RELEASE_CREATE,
        MAINTENANCE_OP_ZARR_METADATA_CONSOLIDATE,
        MAINTENANCE_OP_SNAPSHOT_RESTORE,
    }
)
RUN_JOURNAL_FILENAME = "plan.json"
RUN_JOURNAL_SCHEMA_VERSION: Final = "v1"
"""The schema version of every run journal envelope this version writes and reads."""
METADATA_REVISION_RUN_PREFIX: Final = "zarr-metadata-revision-"
"""The prefix of every Zarr metadata revision run id."""
SNAPSHOT_RESTORE_RUN_PREFIX: Final = "snapshot-restore-"
"""The prefix of every snapshot restore run id."""
ARCHIVE_CREATE_RUN_PREFIX: Final = "archive-create-"
"""The prefix of every archive create run id."""
ARCHIVE_CREATE_JOURNAL_KIND: Final = "archive-create"
"""The `kind` an archive create run's journal names."""
MAINTENANCE_KIND = "maintenance"


def canonical_index_bytes(index: dict[str, Any]) -> bytes:
    """Return the canonical UTF-8 JSON encoding of a resolved-index payload."""

    return json.dumps(index, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )


canonical_json_bytes = canonical_index_bytes
"""Return the canonical UTF-8 JSON encoding of any JSON object: sorted keys, no whitespace."""


SourceRefKind = Literal["path", "uri", "identifier"]


@dataclass(frozen=True, slots=True, kw_only=True)
class ItemManifestEntry:
    """A single entry in a content-addressed item manifest.

    Manifest entries let the engine plan an ``IrregularTimeAxis`` axis once and
    hand deterministic per-item work to parallel workers without a second
    discovery pass. Each entry pins one source item to one axis coordinate via
    a content-address (``identity_hash``) plus a caller-defined stable
    reference (``source_ref``).

    The manifest is deterministic-planning-and-worker-reuse data only. It is
    NOT a general provenance system: no timestamps, user metadata, plugin
    versions, or processing lineage are stored here. Add those to a separate
    subsystem if they are ever needed.

    Attributes:
        identity_hash: Content-address of the item (SHA-256 hex of the item
            contents, or a caller-defined stable identity string). Must be
            unique within a manifest.
        coordinate_value: The resolved axis coordinate for this item. Type
            depends on the axis kind (ISO string, integer, etc.). Must be
            JSON-native (``str``, ``int``, ``float``, ``bool``, ``None``);
            non-native values will fail loudly at
            `canonical_index_bytes` serialisation.
        source_ref: A stable reference the caller can dereference to load the
            item at write time. Interpretation is fixed by ``source_ref_kind``.
            Must be non-empty.
        source_ref_kind: Declares how ``source_ref`` is interpreted, and the
            stability contract the caller promises:

            - ``"path"``: absolute filesystem path guaranteed stable for the
              cube's lifetime.
            - ``"uri"``: stable URL (e.g. ``s3://bucket/key``) guaranteed
              dereferenceable for the cube's lifetime.
            - ``"identifier"``: plugin-defined stable identifier resolvable by
              the plugin's own logic for the cube's lifetime.

            Callables that close over ``source_ref`` (e.g. lazy WriteIntent
            payloads) are safe if and only if the plugin honours the declared
            stability contract for the whole dispatch window.
    """

    identity_hash: str
    coordinate_value: Any
    source_ref: str
    source_ref_kind: SourceRefKind

    def to_canonical_dict(self) -> dict[str, Any]:
        """Return the deterministic JSON-native dict for canonical serialisation."""

        return {
            "identity_hash": self.identity_hash,
            "coordinate_value": self.coordinate_value,
            "source_ref": self.source_ref,
            "source_ref_kind": self.source_ref_kind,
        }


def validate_manifest_entries(entries: list[ItemManifestEntry]) -> None:
    """Validate the invariants of a content-addressed item manifest.

    Checks:

    - Every ``source_ref`` is non-empty.
    - No two entries share the same ``identity_hash``.
    - No two entries share the same ``coordinate_value`` (pairwise distinct).

    Args:
        entries: The manifest entries to validate.

    Raises:
        ValueError: On any invariant violation, with a message naming the
            duplicated value or the offending entry.
    """

    seen_hashes: set[str] = set()
    seen_coords: list[Any] = []
    for entry in entries:
        if not entry.source_ref:
            raise ValueError(
                "ItemManifestEntry.source_ref must be non-empty "
                f"(identity_hash={entry.identity_hash!r})"
            )
        if entry.identity_hash in seen_hashes:
            raise ValueError(
                f"duplicate identity_hash in manifest entries: {entry.identity_hash!r}"
            )
        seen_hashes.add(entry.identity_hash)
        # coordinate_value equality is checked linearly — the values may be
        # unhashable JSON structures (e.g. list, dict) so a set is unsafe.
        for existing in seen_coords:
            if existing == entry.coordinate_value:
                raise ValueError(
                    f"duplicate coordinate_value in manifest entries: {entry.coordinate_value!r}"
                )
        seen_coords.append(entry.coordinate_value)


def compute_resolved_index_identity_hash(
    index: dict[str, Any],
    items: Sequence[ItemManifestEntry] | Sequence[dict[str, Any]] | None = None,
) -> str:
    """Compute the SHA-256 identity hash for a resolved-index record.

    ASYMMETRIC by design (byte-parity requirement): when ``items`` is ``None``
    the hash is byte-identical to pre-manifest records
    (``sha256(canonical_index_bytes(index))``). When ``items`` is present,
    both ``index`` and the sorted ``items`` list fold into the hash. This
    preserves the ``identity_hash`` of existing ``RegularTimeAxis`` and
    ``IntegerAxis`` cubes across the schema addition and lets the manifest
    act as a freeze-detection mechanism for ``IrregularTimeAxis`` cubes:
    adding or removing an item changes the recorded hash.

    Items are sorted by ``identity_hash`` before hashing so the resulting
    value is invariant under input order.

    Args:
        index: The resolved-index payload dict (as returned by
            ``ResolvedIndex.canonical_index_payload``).
        items: Optional manifest entries. Accepts either
            ``ItemManifestEntry`` instances (canonicalised via
            ``entry.to_canonical_dict()``) or already-canonicalised dicts
            (as produced by `ResolvedIndexRecord.from_json_bytes`).

    Returns:
        Lowercase-hex SHA-256 digest (64 characters).
    """

    if items is None:
        return hashlib.sha256(canonical_index_bytes(index)).hexdigest()
    items_dicts: list[dict[str, Any]] = [
        entry.to_canonical_dict() if isinstance(entry, ItemManifestEntry) else entry
        for entry in items
    ]
    sorted_items = sorted(items_dicts, key=lambda entry: entry["identity_hash"])
    combined = {"index": index, "items": sorted_items}
    return hashlib.sha256(canonical_index_bytes(combined)).hexdigest()


@dataclass(frozen=True, slots=True)
class WriteDomain:
    """Stable conflict key for mutually exclusive physical writes."""

    product: str
    category: str
    name: str

    @property
    def identifier(self) -> str:
        """Return the canonical product:category:name identifier string."""
        return f"{self.product}:{self.category}:{self.name}"

    @property
    def claim_name(self) -> str:
        """Return the SHA-256 hashed filename for the claim file."""
        digest = hashlib.sha256(self.identifier.encode("utf-8")).hexdigest()
        return f"{digest}.json"


EXCLUSIVE_MAINTENANCE_NAME: Final = "exclusive"
"""Name of the maintenance claim domain that excludes every other recorded writer."""


def exclusive_maintenance_domain(product: str) -> WriteDomain:
    """Return the product's exclusive maintenance domain, `<product>:maintenance:exclusive`."""
    return WriteDomain(product=product, category="maintenance", name=EXCLUSIVE_MAINTENANCE_NAME)


def run_admission_domain(product: str) -> WriteDomain:
    """Return the domain every run start holds from its peer comparison to its start record."""
    return WriteDomain(product=product, category="run_admission", name="all")


ADMISSION_CLAIM_DOMAINS: Final[Mapping[str, tuple[str, ...]]] = MappingProxyType(
    {
        # The exclusive claim, each per-operation claim of a maintenance run, and the claims of
        # `chunks delete` and scrub (deletion.py names them by operation).
        "maintenance": (
            EXCLUSIVE_MAINTENANCE_NAME,
            *sorted(MAINTENANCE_OPS),
            "delete_chunks",
            "delete_spans",
        ),
        "fresh_output": ("product",),
        "resolved_index": ("current",),
        "coord_materialization": ("all",),
        # A run start takes it before its attempt marker exists, so no marker covers it.
        "run_admission": ("all",),
        "zarr_schema_global": ("{group}:setup",),
        "zarr_append": ("{group}",),
    }
)
"""The claims the admission reads by key: category to claim names, `{group}` per stored group."""

MARKER_COVERED_CATEGORIES: Final = frozenset(
    {"zarr_region", "parquet_path", "zarr_append", "zarr_schema_global"}
)
"""Claim categories an attempt takes only while it holds a marker; the marker check covers them.

Acquisition refuses such a claim once the attempt's marker is a tombstone or gone, so a claim
on a group the store does not hold yet needs no read by key. `zarr_append` and
`zarr_schema_global` are also read by key per stored group.
"""

_GROUP_FIELD: Final = "{group}"
"""The field of a claim name in `ADMISSION_CLAIM_DOMAINS` that stands for a stored group."""

_ROOT_GROUPS: Final = ("", "/")
"""The root group, as writers spell it in a per-group claim name."""


def admission_domain_ids(product: str, groups: Sequence[str]) -> tuple[str, ...]:
    """Return the domain id of every claim the admission reads for `product` and its `groups`.

    The root group is always read, in both its spellings.
    """
    every = (*_ROOT_GROUPS, *groups)
    return tuple(
        WriteDomain(product=product, category=category, name=name.format(group=group)).identifier
        for category, names in ADMISSION_CLAIM_DOMAINS.items()
        for name in names
        for group in (every if _GROUP_FIELD in name else ("",))
    )


@dataclass(slots=True)
class ChunkEvent:
    """Authoritative immutable event stored in the product WAL."""

    event_id: str
    event_type: str
    product: str
    run_id: str
    timestamp: float
    record: dict[str, Any]
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the event to a JSON-compatible dict for WAL storage."""
        payload = {
            "schema_version": RUN_EVENT_SCHEMA_VERSION,
            "event_id": self.event_id,
            "event_type": self.event_type,
            "product": self.product,
            "run_id": self.run_id,
            "timestamp": float(self.timestamp),
            "record": dict(self.record),
        }
        if self.meta:
            payload["meta"] = dict(self.meta)
        return payload


IndexEnsuredOutcome = Literal[
    "created",
    "matched_existing",
    "conflict_refused",
    "rebuilt",
]


@dataclass(frozen=True, slots=True, kw_only=True)
class IndexEnsuredEvent:
    """WAL audit event for an ensured resolved index."""

    run_id: str
    product: str
    identity_hash: str
    axis_kinds: tuple[str, ...]
    groups: tuple[str, ...]
    outcome: IndexEnsuredOutcome
    timestamp: str

    def __post_init__(self) -> None:
        if not isinstance(self.axis_kinds, tuple):
            raise TypeError(f"axis_kinds must be a tuple, got {type(self.axis_kinds).__name__}")
        if not isinstance(self.groups, tuple):
            raise TypeError(f"groups must be a tuple, got {type(self.groups).__name__}")
        if self.outcome not in INDEX_ENSURED_OUTCOMES:
            raise ValueError(
                f"outcome must be one of {sorted(INDEX_ENSURED_OUTCOMES)!r}, got {self.outcome!r}"
            )
        object.__setattr__(self, "axis_kinds", tuple(sorted(self.axis_kinds)))
        object.__setattr__(self, "groups", tuple(sorted(self.groups)))

    def to_dict(self) -> dict[str, Any]:
        """Serialize the event to a JSON-compatible dict for WAL storage."""

        return {
            "schema_version": SCHEMA_VERSION,
            "run_id": self.run_id,
            "product": self.product,
            "identity_hash": self.identity_hash,
            "axis_kinds": list(self.axis_kinds),
            "groups": list(self.groups),
            "outcome": self.outcome,
            "timestamp": self.timestamp,
        }


CLAIM_STATE_HELD: Final = "held"
CLAIM_STATE_RELEASED: Final = "released"
ClaimState = Literal["held", "released"]
"""The state of a claim record: held by its owner, or released and free to acquire."""


@dataclass(slots=True)
class ClaimInfo:
    """Projected information for one held write-domain claim.

    Attributes:
        product: The logical product name.
        domain: The canonical write-domain identifier.
        owner_id: The owner the claim was acquired for.
        claim_path: The URI of the claim record.
        acquired_at: When the claim was acquired, in seconds since the epoch.
        last_heartbeat_at: When the owner last renewed the claim, in seconds since the epoch.
        heartbeat_interval_s: How often the owner renews the claim.
        stale_threshold_s: How long without a renewal makes the claim stale.
        incarnation: The id of this acquisition, or `None` for a record of an older version.
        revision: The id of the last write of the record, or `None` for an older record.
    """

    product: str
    domain: str
    owner_id: str
    claim_path: str
    acquired_at: float
    last_heartbeat_at: float
    heartbeat_interval_s: int
    stale_threshold_s: int
    incarnation: str | None = None
    revision: str | None = None

    @property
    def stale(self) -> bool:
        """True if the claim has not received a heartbeat within the stale threshold."""
        return (time.time() - float(self.last_heartbeat_at)) > float(self.stale_threshold_s)


@dataclass(slots=True)
class ClearSweepResult:
    """Result of a bulk stale-claim clear operation."""

    previewed: list[str] = field(default_factory=list)
    cleared: list[str] = field(default_factory=list)
    skipped_fresh: list[str] = field(default_factory=list)
    skipped_missing: list[str] = field(default_factory=list)


@dataclass(slots=True)
class AbandonSweepResult:
    """Result of a bulk stale-run abandonment operation.

    Attributes:
        previewed: Run ids that were stale when the sweep listed them. A dry run leaves out
            a run whose exclusive maintenance claim is fresh in the claim listing.
        abandoned: Run ids the sweep abandoned that have no live attempt left in the marker
            listing it captured at its start. A restart after that capture is not in the listing.
        skipped_fresh: Run ids whose heartbeat refreshed before the abandon, whose
            exclusive maintenance claim is fresh, or that a live attempt in the captured
            marker listing still runs.
        skipped_already_terminal: Run ids that were terminal or gone before the abandon.
        skipped_damaged: Run ids whose run record is damaged. Their age cannot be trusted, so
            the sweep leaves them; abandon each by its id.
        released_claims: Claim domains the sweep deletes, sorted: stale claims whose owner
            resolves to one terminal run alone. A dry run lists those it would delete.
        skipped_claims: Claim domains of terminal runs the sweep leaves, sorted: fresh,
            renewed or changed claims, or an ambiguous owner. A dry run lists those it would
            leave.
    """

    previewed: list[str] = field(default_factory=list)
    abandoned: list[str] = field(default_factory=list)
    skipped_fresh: list[str] = field(default_factory=list)
    skipped_already_terminal: list[str] = field(default_factory=list)
    skipped_damaged: list[str] = field(default_factory=list)
    released_claims: list[str] = field(default_factory=list)
    skipped_claims: list[str] = field(default_factory=list)


class RunAlreadyTerminalError(ManifestError):
    """A run's run.json is terminal already, so this process records no outcome for it.

    Another process abandoned or finished the run. The refusing call writes nothing.
    """


class RunCompletedFirstError(RunAlreadyTerminalError):
    """A failure was asked for an attempt whose own completion had already taken effect.

    The run stays complete: `run.json` records the completion and no failure is numbered.
    """


class CommitOutcomeUnknownError(ManifestError):
    """The attempt's terminal entry may exist, but reading the ledger back failed.

    The attempt keeps its pending token; its next terminal record looks for that entry first.
    """


class LayoutUnknownError(ManifestError):
    """The store's `schema.json` names a layout this version does not write; nothing is written."""


@dataclass(slots=True)
class RunInfo:
    """Projected information for one ingestion run."""

    product: str
    run_id: str
    status: str
    run_dir: str
    run_uri: str
    started_at: float
    updated_at: float
    completed_at: float | None
    events: int
    parts: int
    error: str | None = None
    stale_threshold_s: int = DEFAULT_RUN_STALE_THRESHOLD_S
    slot_range: tuple[int, int] | None = None
    """Half-open slot range [start, end) for parallel ingestion pods.

    None for single-pod runs.
    """
    slot_group: str | None = None
    timestamps_skipped: int = 0
    """Number of timestamps skipped (already present) during this run, when known."""
    ledger_number: int | None = None
    """The number of the ledger entry that decides the run's state; None when no entry decides it."""

    @property
    def stale(self) -> bool:
        """True if a started run has not been updated within the stale threshold.

        A damaged run is never stale, because its age cannot be trusted.
        """
        if self.is_terminal or self.is_damaged:
            return False
        return (time.time() - float(self.updated_at)) > float(self.stale_threshold_s)

    @property
    def is_terminal(self) -> bool:
        """True if the run status is complete, failed, or abandoned."""
        return is_terminal_status(self.status)

    @property
    def is_damaged(self) -> bool:
        """True if the run record cannot be read as a valid record; `error` says why."""
        return is_damaged_status(self.status)


def scopes_meet(
    range_a: tuple[int, int] | None,
    group_a: str | None,
    range_b: tuple[int, int] | None,
    group_b: str | None,
) -> bool:
    """Tell whether two run scopes, a half-open slot range and a slot group each, meet.

    Two set groups that differ never meet. Otherwise an absent range meets everything,
    and two ranges meet when they share a slot: `(0, 3)` and `(3, 5)` do not.
    Staleness and damage are the caller's.
    """
    if group_a is not None and group_b is not None and group_a != group_b:
        return False
    if range_a is None or range_b is None:
        return True
    return range_a[0] < range_b[1] and range_b[0] < range_a[1]


@dataclass(frozen=True, slots=True)
class UnfinishedRuns:
    """The answer to "is any run of the product unfinished or damaged?".

    Attributes:
        runs: Each run that is started or damaged.
        unreadable: `(run_id, error)` for each run that storage could not read.
    """

    runs: tuple[RunInfo, ...]
    unreadable: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class RunProducer:
    """The producer record of a run, as its `run_started` event holds it.

    Attributes:
        plugin: The plugin name the record holds; empty when it holds none.
        details: The whole producer record, read-only.
    """

    plugin: str
    details: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class KeyWrite:
    """The completed run whose journal last wrote one attribute key.

    Attributes:
        run_id: The run that wrote the key.
        started_at: When that run started; the latest start decides.
        digest: The digest of the value the run wrote.
        restore: True when a snapshot restore wrote it, False for a metadata revision.
    """

    run_id: str
    started_at: float
    digest: str
    restore: bool


@dataclass(slots=True)
class SpanCoverage:
    """Coverage information for a span record.

    Strategy-neutral: supports both xarray-append (``time_index_ranges``)
    and direct zarr-python region writes (``region_spec``).  At least one
    of ``time_index_ranges`` or ``region_spec`` should be set for
    meaningful coverage, but both default to ``None`` so construction
    never fails.

    ``chunk_len_used`` records the STORED chunk length of the append
    dimension that was actually used for alignment decisions during this
    write. For existing groups this is the chunk length read from the
    Zarr metadata (authoritative); for new groups it is the configured
    chunk length. The value is optional (``None`` for legacy records and
    for spans that never resolved a chunk length) so old WAL records
    without this field continue to parse cleanly. Consumers today are
    observability (``chunk_len_used`` propagated through
    ``PipelineResult.metrics`` and the recording layer) and the
    ``chunks list`` CLI display (``_span_payload`` renders it per span).
    """

    group: str
    arrays: list[str]
    time_index_ranges: list[list[int]] | None = None
    aligned: bool = True
    state_array: str | None = None
    state_deleted_value: int = STATE_DELETED_BY_FIRECUBE
    time_min: str | None = None
    time_max: str | None = None
    region_spec: dict[str, Any] | None = None
    write_strategy: str | None = None
    time_dim_name: str | None = None
    chunk_len_used: int | None = None

    @property
    def timestamps_written(self) -> int:
        """Total number of time indices covered by all ranges."""
        if not self.time_index_ranges:
            return 0
        return sum(end - start + 1 for start, end in self.time_index_ranges)


def build_span_entry(
    *,
    run_id: str,
    batch_id: str,
    group: str,
    meta: dict[str, Any],
    arrays: list[str],
    time_index_ranges: list[list[int]] | None = None,
    status: str = "active",
    reason: str | None = None,
    aligned: bool = True,
    state_array: str | None = None,
    state_deleted_value: int = STATE_DELETED_BY_FIRECUBE,
    region_spec: dict[str, Any] | None = None,
    write_strategy: str | None = None,
    time_dim_name: str | None = None,
    chunk_len_used: int | None = None,
) -> dict[str, Any]:
    """Build a projected span record dict."""
    entry_meta = dict(meta)
    entry_meta["group"] = group
    entry_meta["batch_id"] = batch_id
    entry_meta["run_id"] = run_id

    effective_ranges = time_index_ranges or []
    span_payload: dict[str, Any] = {
        "arrays": arrays,
        "time_index_ranges": effective_ranges,
        "timestamps_written": sum(end - start + 1 for start, end in effective_ranges),
        "aligned": aligned,
        "state_array": state_array,
        "state_deleted_value": state_deleted_value,
    }
    if reason:
        span_payload["reason"] = reason
    if region_spec is not None:
        span_payload["region_spec"] = region_spec
    if write_strategy is not None:
        span_payload["write_strategy"] = write_strategy
    if time_dim_name is not None:
        span_payload["time_dim_name"] = time_dim_name
    if chunk_len_used is not None:
        span_payload["chunk_len_used"] = int(chunk_len_used)

    return {
        "key": f"span_{run_id}_{batch_id}_{group}".strip("_"),
        "type": "span",
        "size": 0,
        "timestamp": time.time(),
        "status": status,
        "meta": entry_meta,
        "span": span_payload,
        "schema_version": SCHEMA_VERSION,
    }


@dataclass
class SpanInfo:
    """Materialized current or historical control-plane record.

    `record` stores slot ranges inclusive; `slot_ranges` reports them half-open.
    """

    key: str
    product: str
    chunk_type: str
    size: int
    timestamp: float
    manifest_path: str
    status: str | None = None
    replaces: float | None = None
    replaced_at: float | None = None
    meta: dict[str, Any] | None = None
    record: dict[str, Any] | None = None

    @property
    def datetime(self) -> datetime:
        """Convert the chunk timestamp to a datetime object."""
        return datetime.fromtimestamp(self.timestamp)

    @property
    def size_mb(self) -> float:
        """Return size in megabytes."""
        return self.size / (1024 * 1024)

    @property
    def is_active(self) -> bool:
        """True if the chunk is not replaced or deleted."""
        return self.status not in {"replaced", "deleted"}

    @property
    def timestamps_written(self) -> int:
        """Extract timestamps_written from the embedded span record, or 0 if absent."""
        if not isinstance(self.record, dict):
            return 0
        span = self.record.get("span", {})
        if not isinstance(span, dict):
            return 0
        return int(span.get("timestamps_written", 0))

    @property
    def slot_ranges(self) -> tuple[tuple[int, int], ...]:
        """Return the slots the record stores as half-open `(start, end)` ranges, in stored order.

        The record stores inclusive `[first, last]` pairs. The view skips an entry that is
        not two integers, or that ends before it starts.
        """
        payload = self.record.get("span") if isinstance(self.record, dict) else None
        entries = payload.get("time_index_ranges") if isinstance(payload, dict) else None
        ranges: list[tuple[int, int]] = []
        for entry in entries if isinstance(entries, (list, tuple)) else ():
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                continue
            try:
                first, last = int(entry[0]), int(entry[1])
            except (TypeError, ValueError):
                continue
            if first <= last:
                ranges.append((first, last + 1))
        return tuple(ranges)


@dataclass(frozen=True, slots=True)
class SpanListing:
    """A span listing and the duplicate active spans found in the same read.

    Attributes:
        spans: The records every filter admits, oldest first, as `list_spans` returns them.
        duplicates: Each pair of active spans of one group that store a common slot.
            The older span comes first. Pairs are ordered by their older span, oldest first.
    """

    spans: tuple[SpanInfo, ...]
    duplicates: tuple[tuple[SpanInfo, SpanInfo], ...]


@dataclass
class DeletionPlan:
    """Plan for chunk deletion operations.

    `bases` maps a product to the ledger head its chunks were read at; its removal is
    planned on those records and checks every later entry.
    """

    chunks: list[SpanInfo]
    total_size: int
    products_affected: set[str]
    manifest_files: set[str]
    bases: dict[str, int] = field(default_factory=dict)

    @property
    def count(self) -> int:
        """Number of chunks in the deletion plan."""
        return len(self.chunks)

    @property
    def size_mb(self) -> float:
        """Total size in megabytes."""
        return self.total_size / (1024 * 1024)

    @property
    def size_gb(self) -> float:
        """Total size in gigabytes."""
        return self.total_size / (1024 * 1024 * 1024)


@dataclass(frozen=True, slots=True, kw_only=True)
class ResolvedIndexRecord:
    """On-disk record for an engine-resolved index payload.

    The engine writes it to ``.firecube/index/current.json`` after the first
    successful resolution. Subsequent runs read it back and verify that the
    declared ``IndexSpec`` produces the same ``identity_hash`` before
    writing. Inspect the record with ``firecube zarr index show`` and
    regenerate it from a plugin declaration with
    ``firecube zarr index rebuild`` (from Python:
    ``firecube.ingestor.runtime.index_record.rebuild_index_record``).

    Optional ``items`` carries a content-addressed manifest for
    ``IrregularTimeAxis`` cubes. It is omitted from the wire format and
    ``identity_hash`` for regular / integer axes so those cubes stay
    byte-identical to pre-manifest records
    (see `compute_resolved_index_identity_hash`).
    """

    schema_version: str = "v1"
    recorded_at: str
    recorded_by_run_id: str
    identity_hash: str
    index: dict[str, Any]
    items: tuple[ItemManifestEntry, ...] | None = None

    def __post_init__(self) -> None:
        if len(self.identity_hash) != 64 or not all(
            c in "0123456789abcdef" for c in self.identity_hash
        ):
            raise ValueError(
                f"identity_hash must be a 64-character lowercase hex string, "
                f"got {self.identity_hash!r} (length {len(self.identity_hash)})"
            )
        if self.items is not None and not isinstance(self.items, tuple):
            object.__setattr__(self, "items", tuple(self.items))

    def to_json_bytes(self) -> bytes:
        """Serialise to the on-disk wire format (deterministic, UTF-8 JSON).

        ASYMMETRIC: the ``items`` key is omitted when
        `items` is ``None`` so records for regular / integer axes serialise
        byte-identically to pre-manifest records.
        """

        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "recorded_at": self.recorded_at,
            "recorded_by_run_id": self.recorded_by_run_id,
            "identity_hash": self.identity_hash,
            "index": self.index,
        }
        if self.items is not None:
            payload["items"] = sorted(
                (entry.to_canonical_dict() for entry in self.items),
                key=lambda entry: str(entry["coordinate_value"]),
            )
        return json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    @classmethod
    def from_json_bytes(cls, data: bytes) -> ResolvedIndexRecord:
        """Parse and validate an on-disk resolved-index record."""

        try:
            parsed = json.loads(data)
        except (json.JSONDecodeError, TypeError, UnicodeDecodeError, ValueError) as exc:
            raise ManifestError(f"resolved-index record is not valid JSON: {exc}") from exc

        if not isinstance(parsed, dict):
            raise ManifestError(
                f"resolved-index record must decode to a JSON object, got {type(parsed).__name__}"
            )

        required = {
            "schema_version",
            "recorded_at",
            "recorded_by_run_id",
            "identity_hash",
            "index",
        }
        missing = required - set(parsed)
        if missing:
            raise ManifestError(f"resolved-index record missing required fields: {sorted(missing)}")

        if parsed["schema_version"] != "v1":
            raise ManifestError(
                f"resolved-index record schema_version must be 'v1', got {parsed['schema_version']!r}"
            )

        try:
            index = parsed["index"]
            if not isinstance(index, dict):
                raise TypeError(f"expected dict, got {type(index).__name__}")
            items_raw = parsed.get("items")
            items_parsed = _parse_manifest_items(items_raw) if items_raw is not None else None
            recomputed = compute_resolved_index_identity_hash(index, items_parsed)
        except (TypeError, ValueError) as exc:
            raise ManifestError(
                f"resolved-index record has invalid index structure: {exc}"
            ) from exc

        stored_hash = parsed["identity_hash"]
        if stored_hash != recomputed:
            raise ManifestError(
                "resolved-index record identity-hash mismatch: "
                f"stored={stored_hash!r} recomputed={recomputed!r} "
                "(corrupt on-disk record or tampering)"
            )

        return cls(
            schema_version=parsed["schema_version"],
            recorded_at=parsed["recorded_at"],
            recorded_by_run_id=parsed["recorded_by_run_id"],
            identity_hash=stored_hash,
            index=index,
            items=tuple(items_parsed) if items_parsed is not None else None,
        )


def _parse_manifest_items(raw: Any) -> list[ItemManifestEntry]:
    """Parse a JSON-decoded ``items`` field back into ``ItemManifestEntry`` instances."""

    if not isinstance(raw, list):
        raise TypeError(f"items must be a JSON array, got {type(raw).__name__}")
    parsed: list[ItemManifestEntry] = []
    for i, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise TypeError(f"items[{i}] must be a JSON object, got {type(entry).__name__}")
        missing = {"identity_hash", "coordinate_value", "source_ref", "source_ref_kind"} - set(
            entry
        )
        if missing:
            raise ValueError(f"items[{i}] missing required fields: {sorted(missing)}")
        kind = entry["source_ref_kind"]
        if kind not in {"path", "uri", "identifier"}:
            raise ValueError(
                f"items[{i}].source_ref_kind must be 'path', 'uri', or 'identifier'; got {kind!r}"
            )
        parsed.append(
            ItemManifestEntry(
                identity_hash=entry["identity_hash"],
                coordinate_value=entry["coordinate_value"],
                source_ref=entry["source_ref"],
                source_ref_kind=kind,
            )
        )
    return parsed


@dataclass(frozen=True, slots=True)
class SlotIndexModelRecord:
    """On-disk record for a product's persisted slot-index model.

    Stored at ``.firecube/slot_index/current.json``. The control plane is the
    sole authority for this record; Zarr root attrs are a mirror-only surface.
    """

    model: SlotIndexModel
    identity_hash: str
    schema_version: str
    recorded_at: str
    recorded_by_run_id: str

    def __post_init__(self) -> None:
        if len(self.identity_hash) != 64 or not all(
            c in "0123456789abcdef" for c in self.identity_hash
        ):
            raise ValueError(
                f"identity_hash must be a 64-character lowercase hex string, "
                f"got {self.identity_hash!r} (length {len(self.identity_hash)})"
            )

    def to_json_bytes(self) -> bytes:
        """Serialise to the on-disk wire format (deterministic, UTF-8 JSON)."""
        payload = {
            "schema_version": self.schema_version,
            "recorded_at": self.recorded_at,
            "recorded_by_run_id": self.recorded_by_run_id,
            "identity_hash": self.identity_hash,
            "model": json.loads(self.model.canonical_bytes()),
        }
        return json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    @classmethod
    def from_json_bytes(cls, data: bytes) -> SlotIndexModelRecord:
        """Parse and validate an on-disk slot-index record.

        After parsing, this recomputes ``model.identity_hash`` from the embedded
        model payload and asserts it equals the stored ``identity_hash`` field.
        On mismatch it raises `ManifestError` with a message containing
        ``"identity-hash mismatch"`` and both the stored and recomputed values.

        The cross-check ensures corrupt or tampered records are rejected before
        they propagate into the precedence matrix — the matrix compares the
        stored hash against a plugin-supplied hash, so a divorced stored hash
        would poison every downstream comparison.
        """
        try:
            parsed = json.loads(data)
        except (json.JSONDecodeError, ValueError) as exc:
            raise ManifestError(f"slot-index record is not valid JSON: {exc}") from exc

        required = {
            "schema_version",
            "recorded_at",
            "recorded_by_run_id",
            "identity_hash",
            "model",
        }
        missing = required - set(parsed)
        if missing:
            raise ManifestError(f"slot-index record missing required fields: {sorted(missing)}")

        try:
            model_data = parsed["model"]
            groups = {
                k: SlotAxis(cadence_s=v["cadence_s"], mode=v["mode"])
                for k, v in model_data.get("groups", {}).items()
            }
            model = SlotIndexModel(
                name=model_data["name"],
                epoch=model_data["epoch"],
                groups=groups,
                time_unit=model_data.get("time_unit"),
            )
        except (KeyError, ValueError, TypeError) as exc:
            raise ManifestError(f"slot-index record has invalid model structure: {exc}") from exc

        stored_hash = parsed["identity_hash"]
        recomputed = model.identity_hash
        if stored_hash != recomputed:
            raise ManifestError(
                "slot-index record identity-hash mismatch: "
                f"stored={stored_hash!r} recomputed={recomputed!r} "
                "(corrupt on-disk record or tampering)"
            )

        return cls(
            model=model,
            identity_hash=stored_hash,
            schema_version=parsed["schema_version"],
            recorded_at=parsed["recorded_at"],
            recorded_by_run_id=parsed["recorded_by_run_id"],
        )


InventoryKind = Literal["digest", "s3-versions"]
"""What an inventory records: object digests, or the S3 versions of the objects."""

INVENTORY_KIND_DIGEST: Final = "digest"
INVENTORY_KIND_S3_VERSIONS: Final = "s3-versions"
LIFECYCLE_UNAVAILABLE: Final = "unavailable"
_INVENTORY_KINDS: Final = frozenset({INVENTORY_KIND_DIGEST, INVENTORY_KIND_S3_VERSIONS})
_SHA256_DIGEST: Final = re.compile(r"sha256:[0-9a-f]{64}")


def _optional_text(value: object, name: str) -> None:
    if value is not None and (not isinstance(value, str) or not value):
        raise ValueError(f"{name} must be a non-empty string or None, not {value!r}")


@dataclass(frozen=True, slots=True, kw_only=True)
class InventoryObject:
    """One object of a product, as an inventory manifest lists it.

    Attributes:
        key: The product-relative key, `/`-separated, with no empty, `.` or `..` segment.
        size: The object's length in bytes.
        digest: `sha256:<hex>` of the object's bytes, or `None`.
        version_id: The S3 version id of the object, or `None`.
        etag: The ETag of that version, or `None`.
        delete_marker: Whether the key's latest version is a delete marker.
    """

    key: str
    size: int
    digest: str | None = None
    version_id: str | None = None
    etag: str | None = None
    delete_marker: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.key, str) or not self.key:
            raise ValueError(f"an inventory key is a non-empty string, not {self.key!r}")
        if any(segment in {"", ".", ".."} for segment in self.key.split("/")):
            raise ValueError(f"inventory key {self.key!r} has an empty, '.' or '..' segment")
        if isinstance(self.size, bool) or not isinstance(self.size, int) or self.size < 0:
            raise ValueError(f"the size of {self.key!r} is not a non-negative integer")
        if self.digest is not None and (
            not isinstance(self.digest, str) or not _SHA256_DIGEST.fullmatch(self.digest)
        ):
            raise ValueError(f"the digest of {self.key!r} is not sha256:<64 hex digits>")
        _optional_text(self.version_id, f"the version id of {self.key!r}")
        _optional_text(self.etag, f"the etag of {self.key!r}")
        if not isinstance(self.delete_marker, bool):
            raise ValueError(f"the delete marker flag of {self.key!r} is not a boolean")


@dataclass(frozen=True, slots=True, kw_only=True)
class Inventory:
    """The objects of a product at one cut, as an inventory manifest records them.

    A `digest` inventory gives every object a digest and no version fields. An
    `s3-versions` inventory gives every object a version id.

    Attributes:
        kind: `digest` or `s3-versions`.
        objects: The objects, sorted by key, one entry per key.
        bucket_versioning: The bucket's versioning state when the inventory was taken, or `None`.
        lifecycle: The bucket's lifecycle rules, `"unavailable"` when unreadable, or `None`.
    """

    kind: InventoryKind
    objects: tuple[InventoryObject, ...]
    bucket_versioning: str | None = None
    lifecycle: Mapping[str, Any] | Literal["unavailable"] | None = None

    def __post_init__(self) -> None:
        if self.kind not in _INVENTORY_KINDS:
            raise ValueError(f"inventory kind must be 'digest' or 's3-versions', not {self.kind!r}")
        if not isinstance(self.objects, tuple) or not all(
            isinstance(item, InventoryObject) for item in self.objects
        ):
            raise ValueError("inventory objects must be a tuple of InventoryObject")
        for before, after in zip(self.objects, self.objects[1:], strict=False):
            if not before.key < after.key:
                raise ValueError(
                    f"inventory keys must be sorted and unique: {before.key!r} comes "
                    f"before {after.key!r}"
                )
        for item in self.objects:
            if self.kind == INVENTORY_KIND_DIGEST and (
                item.digest is None
                or item.version_id is not None
                or item.etag is not None
                or item.delete_marker
            ):
                raise ValueError(
                    f"a digest inventory entry needs a digest and no version fields: {item.key!r}"
                )
            if self.kind == INVENTORY_KIND_S3_VERSIONS and item.version_id is None:
                raise ValueError(f"an s3-versions inventory entry needs a version id: {item.key!r}")
        _optional_text(self.bucket_versioning, "bucket_versioning")
        lifecycle = self.lifecycle
        if isinstance(lifecycle, Mapping):
            # The JSON round trip refuses a value JSON cannot hold and copies the caller's mapping.
            frozen = MappingProxyType(json.loads(canonical_index_bytes(dict(lifecycle))))
            object.__setattr__(self, "lifecycle", frozen)
        elif lifecycle is not None and lifecycle != LIFECYCLE_UNAVAILABLE:
            raise ValueError(
                f"lifecycle must be a mapping, 'unavailable' or None, not {lifecycle!r}"
            )
