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

"""The checkpoint of the ledger: the fold of entries 1 to N, stored in blocks.

Layout `ledger-v1` under `.firecube/checkpoint/`:

- `_hint.json` names the newest checkpoint, `{N, manifest, sha256, written_at}`. It moves
  forward only, by compare-and-swap.
- `manifests/<N div 10000, 8 digits>/<N, 20 digits>.json` describes checkpoint N. It is
  created if absent and holds a digest of itself. Its bytes follow from the ledger alone.
- `blocks/<family>/<block>/<V, 20 digits>-<sha256, 12 hex>.json.gz` holds one version of
  a block, gzip with a fixed header. V is the number of the entry that last changed it.
  The digest is that of the stored bytes, so two writers name every version alike.

A family is a span group, escaped to one path segment, or `~empty` for the empty group.
`~runs` holds run records and `~other` every other record without a group; both are
buckets of the key's sha256. A span record sits in every block of 256 slots that its slots
or its overwritten slots meet. A record of a group without slots sits in block `unslotted`.
Each record keeps where its key was first inserted, so a reader rebuilds the fold's order.
A `~runs` bucket also maps a run id to the blocks of its records. A span whose key drops the
run's trailing `_` is mapped under the run without them as well (`span_alias`). It keeps the
summary of each ended run whose `run.json` recorded that end when the fold read it
(`RunSummary`); the run listing reads it instead of the run's `run.json`. A fold that
rewrites a bucket retries each of its runs that has a winning entry and no summary, and
`chunks compact rebuild` retries every such run. Until then the listing reads that run's
`run.json`.

The writer of every tenth number writes the checkpoint at its number. So does a writer
that saw more than twenty entries after the checkpoint. A reader that meets a damaged hint,
manifest or block answers by the full replay. The next writer that reads a damaged block
rebuilds it from its predecessor and the entries between. When the rebuild does not
reproduce the block's digest, that writer folds every entry from 1 and publishes new blocks.
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import logging
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import chain
from typing import Any, Final, cast
from urllib.parse import quote

from firecube.core.controlplane._event_processor import record_from_event
from firecube.core.controlplane._run_state import (
    LEDGER_WINDOW,
    LedgerEntry,
    LedgerKind,
    RunState,
    classify_entry,
    defers_to_the_run,
)
from firecube.core.controlplane.ranges import normalize_index_ranges, subtract_index_ranges
from firecube.core.controlplane.types import (
    CHECKPOINT_DIRNAME,
    CHECKPOINT_HINT_FILENAME,
    EVENT_REPLACEMENT_COMMITTED,
    EVENT_RUN_STARTED_WITH_REPLACEMENT,
)
from firecube.core.errors import ManifestError
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.filesystem.protocol import ConditionalWrite, PreconditionFailed
from firecube.core.storage.uri import StorageUri

_log = logging.getLogger(__name__)

CHECKPOINT_INTERVAL: Final = 10
"""K: the writer of every K-th ledger number writes a checkpoint."""
LONG_TAIL: Final = 2 * CHECKPOINT_INTERVAL
"""A writer that saw more entries than this after the checkpoint writes one."""
BLOCK_SLOTS: Final = 256
"""The slots of one block of a span group."""
RECORD_BUCKETS: Final = 256
"""The buckets of the `~runs` and the `~other` families."""
MANIFEST_SHARD: Final = 10_000
"""The ledger numbers whose manifests share one manifest directory."""
STALE_HINT_S: Final = 86_400.0
"""A reader warns about a hint older than this."""
RUNS_FAMILY: Final = "~runs"
OTHER_FAMILY: Final = "~other"
EMPTY_GROUP_FAMILY: Final = "~empty"
UNSLOTTED: Final = "unslotted"
NO_ATTEMPT: Final = "~"
"""The attempt key of a winning entry that names no attempt; an attempt id is hex."""
SUMMARY_VERSION: Final = 5
"""The meaning of a manifest's counts, cover, `failed` count and blocks.

Counts and cover take the spans `is_listed_span` admits. `failed` counts as `may_hold_failed_spans`
says. Version 4 kept no run summaries in the `~runs` buckets (`Block.summaries`). Version 3
could keep two copies of a key that two runs spell alike (`span_key_owners`), so readers and
writers ignore it. Version 2 left out a failed run whose spans another attempt recorded. A
manifest without a version counts spans of status `active` only and records no `failed`.
"""
_SPAN_KEY_PREFIX: Final = "span_"
"""The start of the key `build_span_entry` gives a span."""
_UPGRADE_OP_PREFIX: Final = "upgrade:"
"""The token prefix of an entry the upgrade numbers (`_upgrade.UPGRADE_TOKEN_PREFIX`)."""
_GZIP_LEVEL: Final = 6
_MAX_BLOCKS_PER_RECORD: Final = 100_000
_CAS_RETRIES: Final = 8

Location = tuple[str, str]
"""A block: `(family, block)`."""
Seq = tuple[int, int]
"""Where a key was first inserted: the entry number and the event's index in it."""
ReadEvents = Callable[[LedgerEntry], list[dict[str, Any]]]
"""Return the events an entry puts in effect, from its frozen segments.

It raises `ControlPlaneCorruptionError` for a segment that differs from the entry's digest,
so the fold stops and writes no checkpoint.
"""
ReadEntry = Callable[[int], LedgerEntry | None]
"""Return ledger entry `n`, or None when it is absent."""
ReadRun = Callable[[str], Mapping[str, Any] | None]
"""Return the run entry that the `run.json` of a run gives, or None when none can be read."""


class CheckpointDamageError(ManifestError):
    """A hint, manifest or block of the checkpoint does not verify."""


class CheckpointUnavailableError(ManifestError):
    """No checkpoint can be written: an entry is missing or a record cannot be placed."""


# --- names ----------------------------------------------------------------------------------------


def group_family(group: str) -> str:
    """Return the block directory of span group `group`; `~` never appears in an escaped name."""
    return quote(group, safe="").replace("~", "%7E") if group else EMPTY_GROUP_FAMILY


def is_group_family(family: str) -> bool:
    """Tell whether `family` holds the records of one span group."""
    return family not in (RUNS_FAMILY, OTHER_FAMILY)


def bucket_of(key: str) -> str:
    """Return the bucket of `key` in the `~runs` and the `~other` families."""
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return f"{int(digest[:8], 16) % RECORD_BUCKETS:08d}"


def manifest_key(n: int) -> str:
    """Return the manifest of checkpoint `n`, relative to `.firecube/`."""
    return f"{CHECKPOINT_DIRNAME}/manifests/{n // MANIFEST_SHARD:08d}/{n:020d}.json"


def block_key(location: Location, version: int, digest: str) -> str:
    """Return the key of one block version, relative to `.firecube/`."""
    family, block = location
    return f"{CHECKPOINT_DIRNAME}/blocks/{family}/{block}/{version:020d}-{digest[:12]}.json.gz"


def is_bucket_family(family: str) -> bool:
    """Tell whether `family` is a family of hash buckets, `~runs` or `~other`."""
    return family in (RUNS_FAMILY, OTHER_FAMILY)


def empty_bucket_key(location: Location) -> tuple[str, str]:
    """Return the key and the digest the empty version of a bucket would have; none is stored."""
    data = encode_block(Block().canonical(location))
    digest = _sha(data)
    return block_key(location, 0, digest), digest


def hint_uri(control: StorageUri) -> StorageUri:
    """Return the hint below the control root."""
    return control.join(CHECKPOINT_DIRNAME, CHECKPOINT_HINT_FILENAME)


def record_run(record: Mapping[str, Any]) -> str:
    """Return the run id a record's meta names, or the empty string."""
    meta = record.get("meta")
    run_id = meta.get("run_id") if isinstance(meta, dict) else None
    return run_id if isinstance(run_id, str) else ""


def record_location(record: Mapping[str, Any]) -> tuple[str, tuple[str, ...]]:
    """Return the family and the blocks that hold `record`.

    Raises:
        CheckpointUnavailableError: The record's slots meet more blocks than one record may,
            or it is a span the checkpoint cannot answer for exactly (see `_refuse_unplaceable`).
    """
    key = str(record.get("key", "") or "")
    kind = record.get("type")
    meta = record.get("meta") if isinstance(record.get("meta"), dict) else {}
    assert isinstance(meta, dict)
    if kind == "run":
        return RUNS_FAMILY, (bucket_of(key),)
    if kind == "span":
        _refuse_unplaceable(key, record, meta)
    group = meta.get("group")
    if not isinstance(group, str):
        return OTHER_FAMILY, (bucket_of(key),)
    family = group_family(group)
    if kind != "span":
        return family, (UNSLOTTED,)
    blocks: set[int] = set()
    for first, last in _record_slots(record, meta):
        if first < 0:
            first = 0
        if last < first:
            continue
        if last // BLOCK_SLOTS - first // BLOCK_SLOTS > _MAX_BLOCKS_PER_RECORD:
            raise CheckpointUnavailableError(f"Span {key} covers too many slots to place")
        blocks.update(range(first // BLOCK_SLOTS, last // BLOCK_SLOTS + 1))
    if not blocks:
        return family, (UNSLOTTED,)
    return family, tuple(f"{b:08d}" for b in sorted(blocks))


def _refuse_unplaceable(key: str, record: Mapping[str, Any], meta: Mapping[str, Any]) -> None:
    """Refuse a span whose answers the blocks would not give as a span question reads them.

    A span question reads span groups only, so a span needs a group. The cover of a listed
    span must equal its `SpanInfo.slot_ranges`, so each of its pairs is two integers with
    `0 <= first <= last`. A store holding another span keeps no new checkpoint; readers replay.

    Raises:
        CheckpointUnavailableError: The span is one of these.
    """
    if not isinstance(meta.get("group"), str):
        raise CheckpointUnavailableError(f"Span {key} records no group")
    if not is_listed_span(record):
        return
    payload = record.get("span")
    ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
    for pair in ranges if isinstance(ranges, list | tuple) else ():
        well_formed = (
            isinstance(pair, list | tuple)
            and len(pair) == 2
            and all(isinstance(v, int) and not isinstance(v, bool) for v in pair)
            and 0 <= pair[0] <= pair[1]
        )
        if not well_formed:
            raise CheckpointUnavailableError(f"Span {key} records the malformed slots {pair!r}")


def _record_slots(record: Mapping[str, Any], meta: Mapping[str, Any]) -> list[list[int]]:
    payload = record.get("span")
    ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
    return normalize_index_ranges([*_pairs(ranges), *_pairs(meta.get("overwrites_index_ranges"))])


def _pairs(value: Any) -> list[Any]:
    return list(value) if isinstance(value, list) else []


def span_key_owners(key: str, groups: Iterable[str]) -> set[tuple[str, str]]:
    """Return each `(run, group)`, the group taken from `groups`, whose span may be spelled `key`.

    `build_span_entry` joins run, batch and group with `_` and strips `_` from the ends, so
    several runs may spell one key. A run whose trailing `_` the key drops is named by its
    alias (`span_alias`). A key that does not start with `span` has no owner here.
    """
    if key != _SPAN_KEY_PREFIX.rstrip("_") and not key.startswith(_SPAN_KEY_PREFIX):
        return set()
    body = key[len(_SPAN_KEY_PREFIX) :]
    owners: set[tuple[str, str]] = set()
    for group in groups:
        tail = group.rstrip("_")
        if tail and not body.endswith("_" + tail):
            continue
        # `head` is the run, `_` and the batch: the run ends before one of its `_`. A group
        # of `_` alone leaves the batch too, or nothing of either: then the run is `body`.
        head = body[: len(body) - len(tail) - 1] if tail else body
        if not tail:
            owners.add((body, group))
        owners.update((head[:i], group) for i, char in enumerate(head) if char == "_")
    return owners


def span_alias(key: str, run_id: str) -> str | None:
    """Return `run_id` without its trailing `_` when key `key` drops them, else None.

    That happens when batch and group are `_` alone or empty. A fold also remembers such a
    span's blocks under the alias, the run `span_key_owners` names.
    """
    stripped = run_id.rstrip("_")
    if stripped != run_id and key == f"{_SPAN_KEY_PREFIX}{run_id}".rstrip("_"):
        return stripped
    return None


def locations_of(record: Mapping[str, Any]) -> frozenset[Location]:
    """Return every block that holds `record`."""
    family, blocks = record_location(record)
    return frozenset((family, block) for block in blocks)


def _block_range(block: str) -> tuple[int, int] | None:
    """The inclusive slots of a numbered block, or None for `unslotted` and buckets."""
    if not block.isdigit():
        return None
    first = int(block) * BLOCK_SLOTS
    return first, first + BLOCK_SLOTS - 1


def blocks_meeting(first: int, last: int) -> list[str]:
    """Return the numbered blocks that inclusive slots `first` to `last` meet."""
    if last < first or last < 0:
        return []
    return [f"{b:08d}" for b in range(max(first, 0) // BLOCK_SLOTS, last // BLOCK_SLOTS + 1)]


# --- encoding -------------------------------------------------------------------------------------


def _dumps(document: Any, *, sort: bool) -> bytes:
    return json.dumps(document, separators=(",", ":"), sort_keys=sort).encode("utf-8")


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _conditional(fs: StorageFilesystemFull) -> ConditionalWrite:
    return cast(ConditionalWrite, fs)


def _listing(fs: StorageFilesystemFull, uri: StorageUri) -> list[str]:
    """Return the last path segment of each name one fresh listing of `uri` returns."""
    names = cast(Any, fs).ls(uri, detail=False, refresh=True)
    found: list[str] = []
    for item in names:
        name = item.get("name") if isinstance(item, dict) else item
        raw = name.path if isinstance(name, StorageUri) else str(name or "")
        found.append(raw.rstrip("/").rsplit("/", 1)[-1])
    return found


def _parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is None else parsed.astimezone(UTC).replace(tzinfo=None)


def _is_active_span(record: Mapping[str, Any] | None) -> bool:
    """Tell whether `record` is a span whose status is `active`: an overwrite cuts only those."""
    return bool(record) and record.get("type") == "span" and record.get("status") == "active"  # type: ignore[union-attr]


def is_listed_span(record: Mapping[str, Any] | None) -> bool:
    """Tell whether a span question lists `record`: a span not replaced or deleted.

    This is `SpanInfo.is_active`; a failed, skipped or unstated span counts.
    """
    return (
        bool(record)
        and record.get("type") == "span"  # type: ignore[union-attr]
        and record.get("status") not in ("replaced", "deleted")  # type: ignore[union-attr]
    )


def _plugin_of(record: Mapping[str, Any]) -> str:
    meta = record.get("meta")
    plugin = meta.get("plugin") if isinstance(meta, dict) else None
    return plugin if isinstance(plugin, str) else ""


# --- the hint -------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Hint:
    """The stored hint.

    Attributes:
        n: The number of the checkpoint it names.
        manifest: That checkpoint's manifest, relative to `.firecube/`.
        sha256: The sha256 hex of the manifest's stored bytes.
        written_at: When it was written, in epoch seconds, or None.
    """

    n: int
    manifest: str
    sha256: str
    written_at: float | None


def _parse_hint(raw: bytes) -> Hint | None:
    try:
        document = json.loads(bytes(raw).decode("utf-8"))
    except (ValueError, TypeError):
        return None
    if not isinstance(document, dict):
        return None
    n, key, digest = document.get("N"), document.get("manifest"), document.get("sha256")
    written = document.get("written_at")
    if not isinstance(n, int) or isinstance(n, bool) or n < 1:
        return None
    if not isinstance(key, str) or key != manifest_key(n) or not isinstance(digest, str):
        return None
    stamp = float(written) if isinstance(written, int | float) else None
    return Hint(n=n, manifest=key, sha256=digest, written_at=stamp)


def read_hint(fs: StorageFilesystemFull, control: StorageUri) -> Hint | None:
    """Read the hint; None when it is absent or does not parse.

    Raises:
        OSError: Storage failed other than by a missing object.
    """
    try:
        raw = fs.read_bytes(hint_uri(control))
    except FileNotFoundError:
        return None
    return _parse_hint(raw)


def publish_hint(
    fs: StorageFilesystemFull,
    control: StorageUri,
    n: int,
    digest: str,
    *,
    anchored: Callable[[int], bool] | None = None,
) -> bool:
    """Move the hint to checkpoint `n` by compare-and-swap, never back; return whether it moved.

    A hint of a later checkpoint is kept while `anchored` says the ledger holds its entry; a
    later hint without its entry is replaced. One of checkpoint `n` is replaced only when it
    names other manifest bytes; a hint that does not parse is replaced.
    """
    uri = hint_uri(control)
    writes = _conditional(fs)
    for _ in range(_CAS_RETRIES):
        try:
            raw, validator = writes.read_snapshot(uri)
        except FileNotFoundError:
            raw, validator = None, None
        current = None if raw is None else _parse_hint(raw)
        if current is not None and current.n == n and current.sha256 == digest:
            return False
        if current is not None and current.n > n and (anchored is None or anchored(current.n)):
            return False
        data = _dumps(
            {"N": n, "manifest": manifest_key(n), "sha256": digest, "written_at": time.time()},
            sort=True,
        )
        try:
            if validator is None:
                writes.create_if_absent(uri, data)
            else:
                writes.compare_replace(uri, validator, data)
        except (FileExistsError, PreconditionFailed):
            continue
        return True
    raise ManifestError(f"The checkpoint hint {uri.to_str()} kept changing under its writer")


# --- manifests and blocks -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class BlockRef:
    """One block a manifest names.

    Attributes:
        key: The block version, relative to `.firecube/`.
        sha256: The sha256 hex of its stored bytes.
        version: The number of the entry that last changed it.
        slots: For a numbered block of a span group, the merged half-open slots its active
            spans cover inside the block.
        time: The earliest `time_min` and the latest `time_max` of its span records, or None
            when one of them records no parseable bound.
        records: How many records it holds.
    """

    key: str
    sha256: str
    version: int
    slots: tuple[tuple[int, int], ...] = ()
    time: tuple[str, str] | None = None
    records: int = 0

    def document(self, *, group: bool) -> dict[str, Any]:
        """Return the manifest's entry of this block."""
        entry: dict[str, Any] = {"key": self.key, "sha256": self.sha256}
        if group:
            entry["slots"] = [list(pair) for pair in self.slots]
            entry["time"] = list(self.time) if self.time is not None else None
        entry["records"] = self.records
        return entry


@dataclass(slots=True)
class Manifest:
    """A verified manifest.

    Attributes:
        n: Its checkpoint number.
        refs: Every block it names.
        groups: The span group of each group family it names.
        plugins: The listed span records per plugin (see `is_listed_span`).
        active_spans: Their total.
        raw: Its stored bytes.
        failed: The winning entries up to `n` that may leave a failed run with spans
            (`may_hold_failed_spans`), or None when the manifest does not say.
        summary: The version of the meaning of `plugins`, `active_spans`, the cover,
            `failed` and the blocks; `SUMMARY_VERSION` or 1 for a manifest written before it.
    """

    n: int
    refs: dict[Location, BlockRef]
    groups: dict[str, str]
    plugins: dict[str, int]
    active_spans: int
    raw: bytes
    failed: int | None = None
    summary: int = 1

    @property
    def summary_current(self) -> bool:
        """True when its counts, cover, `failed` and blocks mean what this release reads."""
        return self.summary >= SUMMARY_VERSION and self.failed is not None

    @property
    def sha256(self) -> str:
        """The sha256 hex of its stored bytes."""
        return _sha(self.raw)


def manifest_bytes(
    *,
    n: int,
    refs: Mapping[Location, BlockRef],
    groups: Mapping[str, str],
    plugins: Mapping[str, int],
    active_spans: int,
    failed: int,
) -> bytes:
    """Return the stored bytes of a manifest; they follow from the arguments alone.

    The manifest records `SUMMARY_VERSION`, the meaning of its counts and cover.
    """
    by_group: dict[str, dict[str, Any]] = {}
    for family in sorted({f for f, _ in refs if is_group_family(f)}, key=lambda f: groups[f]):
        mine = sorted((block, ref) for (f, block), ref in refs.items() if f == family)
        cover: list[list[int]] = []
        for _, ref in mine:
            cover.extend([first, stop - 1] for first, stop in ref.slots)
        by_group[groups[family]] = {
            "cover": [[first, last + 1] for first, last in normalize_index_ranges(cover)],
            "blocks": {block: ref.document(group=True) for block, ref in mine},
        }
    records = {
        family: {
            block: ref.document(group=False)
            for (f, block), ref in sorted(refs.items())
            if f == family
        }
        for family in (RUNS_FAMILY, OTHER_FAMILY)
        if any(f == family for f, _ in refs)
    }
    body: dict[str, Any] = {
        "N": n,
        "groups": by_group,
        "plugins": dict(sorted(plugins.items())),
        "active_spans": active_spans,
        "records": records,
        "failed": failed,
        "summary": SUMMARY_VERSION,
    }
    body["self"] = _sha(_dumps(body, sort=False))
    return _dumps(body, sort=False)


def parse_manifest(raw: bytes, n: int) -> Manifest:
    """Parse and verify the stored bytes of the manifest of checkpoint `n`.

    Raises:
        CheckpointDamageError: The bytes do not parse, do not match their own digest, or name
            another number or a malformed block.
    """
    try:
        document = json.loads(bytes(raw).decode("utf-8"))
        assert isinstance(document, dict)
        body = {key: value for key, value in document.items() if key != "self"}
        assert document.get("self") == _sha(_dumps(body, sort=False)), "digest"
        assert document.get("N") == n, "number"
        refs: dict[Location, BlockRef] = {}
        groups: dict[str, str] = {}
        for group, entry in dict(document["groups"]).items():
            family = group_family(str(group))
            groups[family] = str(group)
            for block, ref in dict(entry["blocks"]).items():
                refs[(family, str(block))] = _parse_ref((family, str(block)), ref, group=True)
        for family, blocks in dict(document["records"]).items():
            assert family in (RUNS_FAMILY, OTHER_FAMILY), family
            for block, ref in dict(blocks).items():
                refs[(family, str(block))] = _parse_ref((family, str(block)), ref, group=False)
        plugins = {str(k): int(v) for k, v in dict(document["plugins"]).items()}
        active = int(document["active_spans"])
        found = document.get("failed")
        assert found is None or (isinstance(found, int) and not isinstance(found, bool)), "failed"
        summary = document.get("summary", 1)
        assert isinstance(summary, int) and not isinstance(summary, bool), "summary"
    except (AssertionError, ValueError, TypeError, KeyError, AttributeError) as exc:
        raise CheckpointDamageError(f"The manifest of checkpoint {n} is damaged: {exc}") from exc
    return Manifest(
        n=n,
        refs=refs,
        groups=groups,
        plugins=plugins,
        active_spans=active,
        raw=bytes(raw),
        failed=found,
        summary=summary,
    )


def _parse_ref(location: Location, entry: Any, *, group: bool) -> BlockRef:
    assert isinstance(entry, dict)
    key, digest = str(entry["key"]), str(entry["sha256"])
    name = key.rsplit("/", 1)[-1]
    version_text, _, rest = name.partition("-")
    assert key == block_key(location, int(version_text), digest), key
    assert rest == f"{digest[:12]}.json.gz" and len(digest) == 64, key
    slots: tuple[tuple[int, int], ...] = ()
    bounds: tuple[str, str] | None = None
    if group:
        slots = tuple((int(a), int(b)) for a, b in entry["slots"])
        found = entry["time"]
        bounds = None if found is None else (str(found[0]), str(found[1]))
    return BlockRef(
        key=key,
        sha256=digest,
        version=int(version_text),
        slots=slots,
        time=bounds,
        records=int(entry["records"]),
    )


@dataclass(frozen=True, slots=True)
class RunSummary:
    """What the run listing prints of a run that a winning terminal entry ended.

    The fields hold what the run's `run.json` recorded when the fold read it.

    Attributes:
        n: The number of the winning entry that decides the run's state.
        status: The state that entry gives the run: complete, failed or abandoned.
        started_at: Start time, epoch seconds.
        updated_at: Last update time, epoch seconds.
        completed_at: Completion time, epoch seconds, or None.
        events: The number of recorded events.
        parts: The number of event segments.
        error: The recorded error, or None.
        slot_range: The recorded half-open slot range, or None.
        slot_group: The recorded slot group, or None.
        timestamps_skipped: The timestamps the run skipped as already present.
        stale_threshold_s: The run's own stale threshold, or None when it records none.
    """

    n: int
    status: str
    started_at: float
    updated_at: float
    completed_at: float | None
    events: int
    parts: int
    error: str | None
    slot_range: tuple[int, int] | None
    slot_group: str | None
    timestamps_skipped: int
    stale_threshold_s: int | None

    def document(self) -> dict[str, Any]:
        """Return the summary as a block stores it."""
        return {
            "n": self.n,
            "status": self.status,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "completed_at": self.completed_at,
            "events": self.events,
            "parts": self.parts,
            "error": self.error,
            "slot_range": list(self.slot_range) if self.slot_range is not None else None,
            "slot_group": self.slot_group,
            "timestamps_skipped": self.timestamps_skipped,
            "stale_threshold_s": self.stale_threshold_s,
        }

    @classmethod
    def parse(cls, document: Mapping[str, Any]) -> RunSummary:
        """Parse a stored summary.

        Raises:
            ValueError: A field is absent or holds a value of the wrong type.
        """
        slot_range = document["slot_range"]
        if slot_range is not None:
            first, last = (_integer(value) for value in slot_range)
            slot_range = (first, last)
        status = document["status"]
        if not isinstance(status, str) or RunState(status) not in _ENDED_STATES:
            raise ValueError(f"run summary status {status!r}")
        return cls(
            n=_integer(document["n"]),
            status=status,
            started_at=_real(document["started_at"]),
            updated_at=_real(document["updated_at"]),
            completed_at=_optional(_real, document["completed_at"]),
            events=_integer(document["events"]),
            parts=_integer(document["parts"]),
            error=_optional(_text, document["error"]),
            slot_range=slot_range,
            slot_group=_optional(_text, document["slot_group"]),
            timestamps_skipped=_integer(document["timestamps_skipped"]),
            stale_threshold_s=_optional(_integer, document["stale_threshold_s"]),
        )


_ENDED_STATES: Final = frozenset({RunState.COMPLETE, RunState.FAILED, RunState.ABANDONED})


def _integer(value: Any) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{value!r} is not an integer")
    return value


def _real(value: Any) -> float:
    if not isinstance(value, int | float) or isinstance(value, bool):
        raise ValueError(f"{value!r} is not a number")
    return float(value)


def _text(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{value!r} is not a string")
    return value


def _optional[T](convert: Callable[[Any], T], value: Any) -> T | None:
    return None if value is None else convert(value)


def run_summary(
    entry: LedgerEntry, run: Mapping[str, Any] | None, *, winners: Mapping[str, int]
) -> RunSummary | None:
    """Return the summary of the run that winning entry `entry` ends, from its run entry `run`.

    `winners` maps each attempt of the run to the number of its winning entry, `NO_ATTEMPT`
    for none; it includes `entry`. The summary takes the state of `entry`. It needs a
    `run.json` that records that end for the attempt of `entry`. When `entry` is the run's
    newest winner, a `run.json` that records another attempt as failed without a winning
    entry also qualifies (`defers_to_the_run`). That summary keeps no error. Any other record
    gives None, and a reader then reads the run's `run.json` itself.
    """
    if run is None or entry.state is None:
        return None
    record = classify_entry(run)
    attempt = run.get("attempt")
    error = run.get("error")
    if (attempt if isinstance(attempt, str) else None) == entry.attempt:
        if record.state is not entry.state or not (error is None or isinstance(error, str)):
            return None
    elif defers_to_the_run(
        record, attempt, has_own_winner=isinstance(attempt, str) and attempt in winners
    ) and entry.n == max(winners.values(), default=entry.n):
        # The error belongs to an attempt that ended without a ledger number.
        error = None
    else:
        return None
    return RunSummary(
        n=entry.n,
        status=entry.state.value,
        started_at=record.started_at,
        updated_at=record.updated_at,
        completed_at=record.completed_at,
        events=record.events,
        parts=record.parts,
        error=error,
        slot_range=record.slot_range,
        slot_group=record.slot_group,
        timestamps_skipped=record.timestamps_skipped,
        stale_threshold_s=record.stale_threshold_s,
    )


@dataclass(slots=True)
class Block:
    """The content of one block.

    Attributes:
        records: Each key with where it was first inserted and its record.
        where: In a `~runs` bucket, the blocks that hold group records of each run.
        winners: In a `~runs` bucket, per run, the winning terminal entry of each attempt
            that has one. `NO_ATTEMPT` stands for an entry without attempt.
        summaries: In a `~runs` bucket, the stored `RunSummary` of each run that has one.
    """

    records: dict[str, tuple[Seq, dict[str, Any]]] = field(default_factory=dict)
    where: dict[str, set[Location]] = field(default_factory=dict)
    winners: dict[str, dict[str, int]] = field(default_factory=dict)
    summaries: dict[str, dict[str, Any]] = field(default_factory=dict)

    def is_empty(self) -> bool:
        """True when the block holds nothing."""
        return (
            not self.records
            and not any(self.where.values())
            and not self.winners
            and not self.summaries
        )

    def winner(self, key: tuple[str, str | None]) -> int | None:
        """Return the winning terminal entry of attempt `key`, `(run_id, attempt)`, or None."""
        run_id, attempt = key
        return self.winners.get(run_id, {}).get(NO_ATTEMPT if attempt is None else attempt)

    def canonical(self, location: Location) -> bytes:
        """Return the block's JSON as it is stored, before gzip."""
        family, block = location
        document: dict[str, Any] = {
            "family": family,
            "block": block,
            "records": [[s[0], s[1], key, rec] for key, (s, rec) in sorted(self.records.items())],
        }
        where = {run: sorted(list(loc) for loc in locs) for run, locs in self.where.items() if locs}
        if where:
            document["where"] = dict(sorted(where.items()))
        if self.winners:
            document["winners"] = self.winners
        if self.summaries:
            document["summaries"] = self.summaries
        return _dumps(document, sort=True)


def _stored_form(location: Location, block: Block) -> bytes | None:
    """Return the canonical JSON of a block at `location`, or None for an empty block."""
    return None if block.is_empty() else block.canonical(location)


def encode_block(canonical: bytes) -> bytes:
    """Return the stored bytes of a block: gzip with a fixed header."""
    return gzip.compress(canonical, compresslevel=_GZIP_LEVEL, mtime=0)


def decode_block(raw: bytes, location: Location, digest: str) -> Block:
    """Verify and parse the stored bytes of a block.

    Raises:
        CheckpointDamageError: The bytes do not match `digest` or do not hold the block.
    """
    if _sha(raw) != digest:
        raise CheckpointDamageError(f"Block {location} does not match its digest")
    try:
        document = json.loads(gzip.decompress(raw).decode("utf-8"))
        assert isinstance(document, dict)
        assert (document.get("family"), document.get("block")) == location, "location"
        block = Block()
        for first, index, key, record in document["records"]:
            assert isinstance(record, dict) and isinstance(key, str)
            block.records[key] = ((int(first), int(index)), record)
        for run_id, locs in dict(document.get("where") or {}).items():
            block.where[str(run_id)] = {(str(f), str(b)) for f, b in locs}
        for run_id, attempts in dict(document.get("winners") or {}).items():
            block.winners[str(run_id)] = {str(a): int(n) for a, n in dict(attempts).items()}
        for run_id, summary in dict(document.get("summaries") or {}).items():
            RunSummary.parse(summary)
            block.summaries[str(run_id)] = summary
    except (AssertionError, ValueError, TypeError, KeyError, OSError, EOFError) as exc:
        raise CheckpointDamageError(f"Block {location} is damaged: {exc}") from exc
    return block


def block_cover(location: Location, block: Block) -> tuple[tuple[int, int], ...]:
    """Return the merged half-open slots the listed spans of a numbered block cover in it.

    A listed span is one `is_listed_span` admits, as `slot_coverage` counts it. Readers
    leave out of an active span the slots a later active span of another run overwrites,
    and so does this. Such a span sits in every block its overwritten slots meet.
    """
    bounds = _block_range(location[1])
    if bounds is None:
        return ()
    clip = [list(bounds)]
    covered: list[list[int]] = []
    for _, rec in block.records.values():
        if is_listed_span(rec) and not _is_active_span(rec):
            payload = rec.get("span")
            ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
            covered.extend(_intersect(normalize_index_ranges(ranges), clip))
    spans = sorted(
        (
            (float(rec.get("timestamp", 0.0) or 0.0), key, rec)
            for key, (_, rec) in block.records.items()
            if _is_active_span(rec)
        ),
        key=lambda item: (item[0], item[1]),
    )
    for index, (_, _, rec) in enumerate(spans):
        payload = rec.get("span")
        ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
        mine = _intersect(normalize_index_ranges(ranges), clip)
        run_id = record_run(rec)
        for _, _, later in spans[index + 1 :]:
            if record_run(later) == run_id:
                continue
            meta = later.get("meta") if isinstance(later.get("meta"), dict) else {}
            assert isinstance(meta, dict)
            cut = normalize_index_ranges(meta.get("overwrites_index_ranges"))
            if cut:
                mine = subtract_index_ranges(mine, cut)
        covered.extend(mine)
    return tuple((first, last + 1) for first, last in normalize_index_ranges(covered))


def _intersect(ranges: list[list[int]], clip: list[list[int]]) -> list[list[int]]:
    found: list[list[int]] = []
    for first, last in ranges:
        for low, high in clip:
            if first <= high and last >= low:
                found.append([max(first, low), min(last, high)])
    return found


def block_time(block: Block) -> tuple[str, str] | None:
    """Return the earliest `time_min` and latest `time_max` of a block's span records."""
    low: datetime | None = None
    high: datetime | None = None
    for _, rec in block.records.values():
        if rec.get("type") != "span":
            continue
        meta = rec.get("meta") if isinstance(rec.get("meta"), dict) else {}
        assert isinstance(meta, dict)
        first, last = _parse_time(meta.get("time_min")), _parse_time(meta.get("time_max"))
        if first is None or last is None:
            return None
        low = first if low is None or first < low else low
        high = last if high is None or last > high else high
    return None if low is None or high is None else (low.isoformat(), high.isoformat())


# --- the store ------------------------------------------------------------------------------------


class CheckpointStore:
    """The checkpoint objects of one control root, read and written through one driver."""

    def __init__(self, fs: StorageFilesystemFull, control: StorageUri) -> None:
        self.fs = fs
        self.control = control

    def uri(self, key: str) -> StorageUri:
        """Return the object `key`, relative to `.firecube/`."""
        return self.control.join(*key.split("/"))

    def read_manifest(self, n: int, *, digest: str | None = None) -> Manifest:
        """Read and verify the manifest of checkpoint `n`, against `digest` when it is given.

        Raises:
            CheckpointDamageError: It is missing, damaged, or does not match `digest`.
        """
        try:
            raw = self.fs.read_bytes(self.uri(manifest_key(n)))
        except FileNotFoundError as exc:
            raise CheckpointDamageError(f"The manifest of checkpoint {n} is missing") from exc
        if digest is not None and _sha(raw) != digest:
            raise CheckpointDamageError(f"The manifest of checkpoint {n} does not match the hint")
        return parse_manifest(raw, n)

    def newest_manifest(self, head: int) -> Manifest | None:
        """Return the newest manifest at or before `head` that verifies, from one listing.

        The manifest directory of `head` is listed, and the one before it when that holds
        none that verifies.
        """
        shard = head // MANIFEST_SHARD
        for directory in (shard, shard - 1):
            if directory < 0:
                break
            uri = self.control.join(CHECKPOINT_DIRNAME, "manifests", f"{directory:08d}")
            try:
                names = _listing(self.fs, uri)
            except FileNotFoundError:
                continue
            numbers = sorted(
                (
                    int(name[:-5])
                    for name in names
                    if name.endswith(".json") and name[:-5].isdigit()
                ),
                reverse=True,
            )
            for n in numbers:
                if n > head:
                    continue
                with contextlib.suppress(CheckpointDamageError):
                    return self.read_manifest(n)
        return None

    def base(self, head: int, hint: Hint | None) -> Manifest | None:
        """Return the checkpoint a reader or writer starts from at ledger head `head`.

        The hint's manifest when it matches the hint; otherwise the newest manifest that
        verifies; None when there is none.
        """
        if hint is not None and hint.n <= head:
            with contextlib.suppress(CheckpointDamageError):
                return self.read_manifest(hint.n, digest=hint.sha256)
        return self.newest_manifest(head)

    def read_block(self, ref: BlockRef, location: Location) -> Block:
        """Read and verify one block version.

        Raises:
            CheckpointDamageError: It is missing or damaged.
        """
        try:
            raw = self.fs.read_bytes(self.uri(ref.key))
        except FileNotFoundError as exc:
            raise CheckpointDamageError(f"Block {ref.key} is missing") from exc
        return decode_block(raw, location, ref.sha256)

    def read_bucket(self, refs: Mapping[Location, BlockRef], location: Location) -> Block:
        """Read a `~runs` or `~other` bucket with one call, whether the checkpoint holds it or not.

        Which buckets exist depends on how many records hashed into them, so on the prior
        runs. A bucket the checkpoint does not name is read at its empty version's key
        (`empty_bucket_key`), which no writer stores, and a miss there is the empty bucket.

        Raises:
            CheckpointDamageError: The named bucket is missing or damaged, or the empty
                version's key holds bytes that are not the empty bucket.
        """
        ref = refs.get(location)
        if ref is not None:
            return self.read_block(ref, location)
        key, digest = empty_bucket_key(location)
        try:
            raw = self.fs.read_bytes(self.uri(key))
        except FileNotFoundError:
            return Block()
        block = decode_block(raw, location, digest)
        if not block.is_empty():
            raise CheckpointDamageError(f"Block {key} is not the empty bucket")
        return block

    def put(self, key: str, data: bytes) -> None:
        """Store `data` at `key`; a stored object with other bytes is replaced by compare-and-swap."""
        uri = self.uri(key)
        writes = _conditional(self.fs)
        for _ in range(_CAS_RETRIES):
            try:
                writes.create_if_absent(uri, data)
                return
            except FileExistsError:
                pass
            try:
                stored, validator = writes.read_snapshot(uri)
            except FileNotFoundError:
                continue
            if bytes(stored) == data:
                return
            try:
                writes.compare_replace(uri, validator, data)
                return
            except PreconditionFailed:
                continue
        raise ManifestError(f"Checkpoint object {uri.to_str()} kept changing under its writer")

    def put_manifest(self, n: int, data: bytes, *, replace: bool = False) -> bytes:
        """Store the manifest of checkpoint `n` and return the bytes that stand there.

        A stored manifest that verifies and counts under the current summary is kept,
        whoever wrote it, unless `replace` asks to replace it. Any other is replaced by
        compare-and-swap.
        """
        uri = self.uri(manifest_key(n))
        writes = _conditional(self.fs)
        for _ in range(_CAS_RETRIES):
            try:
                writes.create_if_absent(uri, data)
                return data
            except FileExistsError:
                pass
            try:
                stored, validator = writes.read_snapshot(uri)
            except FileNotFoundError:
                continue
            stored = bytes(stored)
            if stored == data:
                return data
            try:
                if not replace and parse_manifest(stored, n).summary_current:
                    return stored
            except CheckpointDamageError:
                pass
            try:
                writes.compare_replace(uri, validator, data)
                return data
            except PreconditionFailed:
                continue
        raise ManifestError(f"Checkpoint manifest {uri.to_str()} kept changing under its writer")


# --- the fold -------------------------------------------------------------------------------------


@dataclass(slots=True)
class _Slot:
    """A block while a writer folds entries into it."""

    block: Block
    version: int
    canonical: bytes | None
    changed: bool = False


class Fold:
    """The checkpoint state while a writer folds the entries after its base into it.

    Blocks are read when an effect needs them. An upsert reads the blocks of its record and
    those its run's where map names. A replacement reads the blocks of its entry's footprint.
    A key found in none is sought under every run that may spell it (`span_key_owners`).
    Every other block stays as the base names it.
    `read_entry` reads an earlier entry of a run with several attempts, for the `failed`
    count; without it such an entry counts.
    `read_run` reads the run of each winning terminal entry once, for its `RunSummary`.
    Without it, and for any other terminal entry, the run keeps no summary.
    A `~runs` bucket that an entry changes also gets the summary of each of its runs that has
    a winning entry and none yet (`_retry_summaries`). The retry reads a run once per fold;
    it reads it again after each terminal entry of the run that does not win. A run with
    several winning attempts is read once for each of them.
    """

    def __init__(
        self,
        store: CheckpointStore,
        base: Manifest | None,
        *,
        repair: Callable[[Location, BlockRef], Block] | None = None,
        read_entry: ReadEntry | None = None,
        read_run: ReadRun | None = None,
    ) -> None:
        self._store = store
        self._base = base
        self._repair = repair
        self._read_entry = read_entry
        self._read_run = read_run
        self.n = base.n if base is not None else 0
        self._slots: dict[Location, _Slot] = {}
        self._index: dict[str, frozenset[Location]] = {}
        self._groups: dict[str, str] = dict(base.groups) if base is not None else {}
        self.plugins: dict[str, int] = dict(base.plugins) if base is not None else {}
        self.active_spans = base.active_spans if base is not None else 0
        # A base whose counts mean something else cannot be carried forward (`result`).
        self._summary_known = base is None or base.summary_current
        self.failed = base.failed or 0 if base is not None else 0
        self._touched: set[Location] = set()
        # The runs whose run entry this fold read, or tried to.
        self._runs_read: set[str] = set()

    # --- blocks ---------------------------------------------------------------------------

    def slot(self, location: Location) -> _Slot:
        """Return the block at `location`, read from the base the first time.

        A bucket costs one read from a base whether the base holds it or not, so the calls do
        not depend on which buckets the prior runs filled. Without a base nothing is read.
        """
        found = self._slots.get(location)
        if found is not None:
            return found
        ref = self._base.refs.get(location) if self._base is not None else None
        if ref is None and self._base is not None and is_bucket_family(location[0]):
            self._store.read_bucket(self._base.refs, location)
            found = _Slot(Block(), 0, None)
        elif ref is None:
            found = _Slot(Block(), 0, None)
        else:
            try:
                block = self._store.read_block(ref, location)
            except CheckpointDamageError:
                if self._repair is None:
                    raise
                block = self._repair(location, ref)
            found = _Slot(block, ref.version, block.canonical(location))
        self._slots[location] = found
        for key, (_, record) in found.block.records.items():
            self._index.setdefault(key, locations_of(record))
        return found

    def _known_group_locations(self) -> set[Location]:
        known = set(self._slots)
        if self._base is not None:
            known.update(self._base.refs)
        return {loc for loc in known if is_group_family(loc[0])}

    # --- entries --------------------------------------------------------------------------

    def fold(self, entries: Iterable[LedgerEntry], read_events: ReadEvents) -> None:
        """Fold `entries`, the ones after the current number in number order.

        Raises:
            CheckpointUnavailableError: An entry is missing, out of order, or not placeable.
        """
        for entry in entries:
            if entry.n != self.n + 1:
                raise CheckpointUnavailableError(f"Ledger entry {self.n + 1} is missing")
            self.n = entry.n
            self._touched = set()
            won = self._wins(entry)
            if won and entry.puts_spans_in_effect:
                self._apply(entry, read_events(entry))
            if won and self._counts_as_failed(entry):
                self.failed += 1
            if entry.is_terminal:
                self._summarize(entry, won=won)
            self._settle(entry.n)

    def retry_summaries(self, locations: Iterable[Location] | None = None) -> bool:
        """Retry the missing summaries of the `~runs` buckets `locations`; return whether one is stored.

        Without `locations`, it retries every bucket of the base and of this fold. A bucket
        that gains a summary takes the fold's number as its version.
        """
        if locations is None:
            known = set(self._slots) | (set(self._base.refs) if self._base is not None else set())
            locations = (loc for loc in known if loc[0] == RUNS_FAMILY)
        self._touched = set()
        for location in sorted(set(locations)):
            if self._retry_summaries(self.slot(location).block):
                self._touched.add(location)
        gained = bool(self._touched)
        self._settle(self.n)
        return gained

    def _retry_summaries(self, block: Block) -> bool:
        """Store the summary of each run of a `~runs` bucket that has a winning entry and none.

        It skips a run this fold read already (`Fold`). A run whose `run.json` never catches up
        is read again only when a later fold rewrites its bucket, or at `chunks compact rebuild`.
        Returns whether a summary was stored.
        """
        if self._read_run is None:
            return False
        gained = False
        for run_id in sorted(block.winners.keys() - block.summaries.keys() - self._runs_read):
            self._runs_read.add(run_id)
            found = self._missed_summary(run_id, block.winners[run_id])
            if found is not None:
                block.summaries[run_id] = found.document()
                gained = True
        return gained

    def _missed_summary(self, run_id: str, winners: Mapping[str, int]) -> RunSummary | None:
        """Return the summary of run `run_id`, whose winning entries are `winners`, or None.

        The winning entry of the attempt that `run.json` names decides, else the newest one,
        as `run_summary` judges them. A `run.json` that records no end reads no entry.
        """
        assert self._read_run is not None
        run = self._read_run(run_id)
        if run is None or not classify_entry(run).is_terminal or self._read_entry is None:
            return None
        attempt = run.get("attempt")
        n = winners.get(attempt if isinstance(attempt, str) else NO_ATTEMPT)
        if n is None:
            n = max(winners.values(), default=None)
        if n is None:
            return None
        try:
            entry = self._read_entry(n)
        except (ManifestError, OSError) as exc:
            _log.warning("Run %s not summarized: ledger entry %d not read: %s", run_id, n, exc)
            return None
        if entry is None or entry.run_id != run_id:
            return None
        return run_summary(entry, run, winners=winners)

    def _summarize(self, entry: LedgerEntry, *, won: bool) -> None:
        """Store the `RunSummary` of a winning entry's run, or drop the run's summary.

        A terminal entry that does not win may come with a rewritten `run.json`, so the
        run's summary goes, and the retry of its bucket reads `run.json` again in this fold.
        """
        location = (RUNS_FAMILY, bucket_of(f"run_{entry.run_id}"))
        block = self.slot(location).block
        found = None
        if not won:
            self._runs_read.discard(entry.run_id)
        elif self._read_run is not None:
            self._runs_read.add(entry.run_id)
            winners = block.winners.get(entry.run_id, {})
            found = run_summary(entry, self._read_run(entry.run_id), winners=winners)
        summaries = block.summaries
        if found is not None:
            summaries[entry.run_id] = found.document()
        elif summaries.pop(entry.run_id, None) is None:
            return
        self._touched.add(location)

    def _counts_as_failed(self, entry: LedgerEntry) -> bool:
        """Apply `may_hold_failed_spans` to a winning entry, its run's winners read from its bucket."""
        winners = self._where_slot(entry.run_id).block.winners.get(entry.run_id, {})
        own = NO_ATTEMPT if entry.attempt is None else entry.attempt
        others = [n for attempt, n in winners.items() if attempt != own]
        return may_hold_failed_spans(entry, others, self._kind_of)

    def _kind_of(self, n: int) -> LedgerKind | None:
        """The kind of entry `n`, or None when it cannot be read: the caller counts then."""
        if self._read_entry is None:
            return None
        try:
            found = self._read_entry(n)
        except ManifestError:
            return None
        return None if found is None else found.kind

    def _wins(self, entry: LedgerEntry) -> bool:
        """Tell whether `entry` is the first terminal entry of its attempt, and record it.

        The winners of every attempt numbered before live in the `~runs` bucket of the run.
        So a second terminal entry of an attempt is void however far back the first one is.
        """
        if not entry.is_terminal:
            return False
        if entry.seen is not None and entry.n - entry.seen > LEDGER_WINDOW:
            return False
        location = (RUNS_FAMILY, bucket_of(f"run_{entry.run_id}"))
        bucket = self.slot(location).block
        if bucket.winner(entry.key) is not None:
            return False
        attempt = NO_ATTEMPT if entry.attempt is None else entry.attempt
        bucket.winners.setdefault(entry.run_id, {})[attempt] = entry.n
        self._touched.add(location)
        return True

    def _settle(self, n: int) -> None:
        """Give every block entry `n` changed the version `n`.

        A `~runs` bucket that changes first gets its missing summaries (`_retry_summaries`).
        """
        for location in sorted(self._touched):
            current = self._slots[location]
            canonical = _stored_form(location, current.block)
            if canonical == current.canonical:
                continue
            if location[0] == RUNS_FAMILY and self._retry_summaries(current.block):
                canonical = _stored_form(location, current.block)
                if canonical == current.canonical:
                    continue  # the retry gave back the summary that a void entry dropped
            current.canonical = canonical
            current.version = n
            current.changed = True

    def _apply(self, entry: LedgerEntry, events: list[dict[str, Any]]) -> None:
        for index, event in enumerate(events):
            event_type = str(event.get("event_type", "") or "")
            record = record_from_event(event, _log)
            if event_type == EVENT_RUN_STARTED_WITH_REPLACEMENT:
                continue
            if event_type == EVENT_REPLACEMENT_COMMITTED:
                self._replace(entry, record)
                continue
            key = str(record.get("key", "") or "")
            if key:
                self._upsert(entry, (entry.n, index), key, record)

    def _replace(self, entry: LedgerEntry, record: Mapping[str, Any]) -> None:
        replacing = str(record.get("replacing_run_id", "") or "")
        replaced_at = float(record.get("timestamp", time.time()) or time.time())
        for raw_key in record.get("replaced_span_keys") or []:
            key = str(raw_key or "")
            found = self._find(key, self._footprint_locations(entry)) if key else None
            if found is None:
                continue
            seq, current, old = found
            updated = dict(current)
            updated["status"] = "replaced"
            updated["replaced_by"] = replacing
            updated["replaced_at"] = replaced_at
            self._place(key, seq, current, updated, old, entry)

    def _footprint_locations(self, entry: LedgerEntry) -> list[Location]:
        if entry.footprint is None:
            return sorted(self._known_group_locations())
        found: list[Location] = []
        for group, pairs in entry.footprint.items():
            family = group_family(group)
            for first, last in pairs:
                found.extend((family, block) for block in blocks_meeting(first, last))
            found.append((family, UNSLOTTED))
        return found

    def _upsert(self, entry: LedgerEntry, seq: Seq, key: str, record: dict[str, Any]) -> None:
        new = locations_of(record)
        candidates = list(new)
        if is_group_family(next(iter(new))[0]):
            candidates.extend(sorted(self._where(record_run(record))))
        found = self._find(key, candidates)
        if found is None:
            self._place(key, seq, None, record, frozenset(), entry)
            return
        first, current, old = found
        self._place(key, first, current, record, old, entry)

    def _find(
        self, key: str, candidates: Iterable[Location]
    ) -> tuple[Seq, dict[str, Any], frozenset[Location]] | None:
        """Find the stored copy of `key`: the index, the candidate blocks, then the blocks of its possible owners.

        The last step finds a copy that another run spelled alike (`_owned`).
        """
        for location in chain([*self._index.get(key, ()), *candidates], self._owned(key)):
            held = self.slot(location).block.records.get(key)
            if held is not None:
                return held[0], held[1], self._index.get(key, locations_of(held[1]))
        return None

    def _owned(self, key: str) -> Iterator[Location]:
        """Yield the blocks of every run that may spell `key`, in the families of the base's groups.

        A run's where map names every block of its records. Only a base block can hold a key
        the index does not know, so a fold without a base yields nothing.
        """
        if self._base is None:
            return
        for run_id, group in sorted(span_key_owners(key, self._base.groups.values())):
            family = group_family(group)
            yield from sorted(loc for loc in self._where(run_id) if loc[0] == family)

    def _place(
        self,
        key: str,
        seq: Seq,
        before: dict[str, Any] | None,
        record: dict[str, Any],
        old: frozenset[Location],
        entry: LedgerEntry,
    ) -> None:
        new = locations_of(record)
        for location in old - new:
            self.slot(location).block.records.pop(key, None)
            self._touched.add(location)
        for location in new:
            self.slot(location).block.records[key] = (seq, record)
            self._touched.add(location)
        self._index[key] = new
        family = next(iter(new))[0]
        if is_group_family(family):
            group = (record.get("meta") or {}).get("group")
            self._groups.setdefault(family, str(group))
            run_id = record_run(record)
            if run_id == entry.run_id or before is None or not new <= old:
                self._remember(run_id, new)
                alias = span_alias(key, run_id)
                if alias is not None:
                    self._remember(alias, new)
        self._count(before, -1)
        self._count(record, +1)

    def _count(self, record: Mapping[str, Any] | None, delta: int) -> None:
        if record is None or not is_listed_span(record):
            return
        plugin = _plugin_of(record)
        self.plugins[plugin] = self.plugins.get(plugin, 0) + delta
        if self.plugins[plugin] == 0:
            del self.plugins[plugin]
        self.active_spans += delta

    def _where_slot(self, run_id: str) -> _Slot:
        return self.slot((RUNS_FAMILY, bucket_of(f"run_{run_id}")))

    def _where(self, run_id: str) -> set[Location]:
        return set(self._where_slot(run_id).block.where.get(run_id, ()))

    def _remember(self, run_id: str, locations: frozenset[Location]) -> None:
        current = self._where_slot(run_id)
        known = current.block.where.setdefault(run_id, set())
        if not locations <= known:
            known.update(locations)
            self._touched.add((RUNS_FAMILY, bucket_of(f"run_{run_id}")))

    # --- the result -----------------------------------------------------------------------

    def content(self, location: Location) -> Block | None:
        """Return the content of a block read or written by this fold, or None."""
        found = self._slots.get(location)
        return None if found is None or found.canonical is None else found.block

    def result(self) -> tuple[bytes, dict[str, bytes]]:
        """Return the manifest of the folded checkpoint and the stored bytes of each new block.

        Raises:
            CheckpointUnavailableError: The base's counts and cover mean something else.
        """
        if not self._summary_known:
            raise CheckpointUnavailableError("The base checkpoint counts under an older meaning")
        refs = dict(self._base.refs) if self._base is not None else {}
        objects: dict[str, bytes] = {}
        for location, current in self._slots.items():
            if not current.changed:
                continue
            refs.pop(location, None)
            if current.canonical is None:
                continue
            data = encode_block(current.canonical)
            digest = _sha(data)
            group = is_group_family(location[0])
            ref = BlockRef(
                key=block_key(location, current.version, digest),
                sha256=digest,
                version=current.version,
                slots=block_cover(location, current.block) if group else (),
                time=block_time(current.block) if group else None,
                records=len(current.block.records),
            )
            refs[location] = ref
            objects[ref.key] = data
        groups = {f: self._groups[f] for f, _ in refs if is_group_family(f)}
        manifest = manifest_bytes(
            n=self.n,
            refs=refs,
            groups=groups,
            plugins=self.plugins,
            active_spans=self.active_spans,
            failed=self.failed,
        )
        return manifest, objects


# --- writing --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class WriteResult:
    """What a checkpoint writer did.

    Attributes:
        n: The checkpoint the hint names afterwards, or 0 when none was written.
        written: True when this writer stored its own manifest or moved the hint.
        repaired: The block keys it rewrote because they were damaged or missing.
    """

    n: int
    written: bool
    repaired: tuple[str, ...] = ()


class CheckpointWriter:
    """Write the checkpoint of one control root at a ledger number, step by step.

    Blocks first, then the manifest, then the hint. Every step is create-if-absent or
    compare-and-swap of content that follows from the ledger. A step repeated after an
    unknown outcome, or by a second writer of the same checkpoint, changes nothing.
    The run summaries follow from the `run.json` that `read_run` returns, so two writers
    that read a run before and after its record ends store different bytes; the manifest
    that stands names one of them.
    """

    def __init__(
        self,
        store: CheckpointStore,
        *,
        read_entry: ReadEntry,
        read_events: ReadEvents,
        read_run: ReadRun | None = None,
    ) -> None:
        self._store = store
        self._read_entry = read_entry
        self._read_events = read_events
        self._read_run = read_run
        self._repaired: list[str] = []

    def write(self, target: int, *, hint: Hint | None, verify: bool) -> WriteResult:
        """Write the checkpoint at `target`; with `verify` read and repair every block it names.

        `hint` is the hint as `Ledger.head` verified it, or None. A hint at or past `target`
        ends an unverified write: the hint only moves forward.

        With `verify` the writer also retries the summary of every run that has a winning
        entry and none, at a base of `target` too. When one is stored, its checkpoint
        replaces a stored manifest of `target`.

        A damaged block that does not rebuild to its recorded digest makes the writer fold
        every entry from 1 once. That checkpoint replaces a stored manifest of `target`, so
        its new blocks replace the damaged ones.

        Raises:
            CheckpointUnavailableError: An entry from the base to `target` is missing.
            CheckpointDamageError: A block of the fold from entry 1 is damaged as soon as
                it is stored and does not rebuild.
        """
        if target < 1:
            return WriteResult(n=hint.n if hint else 0, written=False)
        if not verify and hint is not None and hint.n >= target:
            return WriteResult(n=hint.n, written=False)
        base = self._store.base(target, hint)
        if base is not None and not base.summary_current:
            # Its counts and cover mean something else: fold every entry from 1, once.
            _log.info("Checkpoint %d predates the current summary; folding from entry 1", base.n)
            base = None
        try:
            if base is not None and base.n == target and not verify:
                return self._finish(base, verify=verify)
            return self._fold_onto(base, target, verify=verify)
        except CheckpointDamageError as exc:
            _log.warning(
                "Checkpoint %d is not repaired block by block (%s); folding from entry 1",
                target,
                exc,
            )
        return self._fold_onto(None, target, verify=verify, replace=True)

    def _fold_onto(
        self, base: Manifest | None, target: int, *, verify: bool, replace: bool = False
    ) -> WriteResult:
        """Fold the entries after `base` up to `target` and store the checkpoint at `target`.

        With `replace`, its manifest replaces a stored one of `target` that names other bytes.
        With `verify`, the fold retries every run without a summary (`Fold.retry_summaries`).
        A summary it stores so makes the manifest replace a stored one too. A base of
        `target` that gains none stays as it is.
        """
        fold = Fold(
            self._store,
            base,
            repair=self._rebuild,
            read_entry=self._read_entry,
            read_run=self._read_run,
        )
        fold.fold(self._entries((base.n if base else 0) + 1, target), self._read_events)
        if verify and fold.retry_summaries():
            replace = True
        elif base is not None and base.n == target:
            return self._finish(base, verify=verify)
        manifest, objects = fold.result()
        for key, data in sorted(objects.items()):
            self._store.put(key, data)
        stored = self._store.put_manifest(target, manifest, replace=replace)
        return self._finish(parse_manifest(stored, target), verify=verify, wrote=True)

    def _finish(self, manifest: Manifest, *, verify: bool, wrote: bool = False) -> WriteResult:
        if verify:
            for location, ref in sorted(manifest.refs.items()):
                try:
                    self._store.read_block(ref, location)
                except CheckpointDamageError:
                    self._rebuild(location, ref)
        moved = publish_hint(
            self._store.fs,
            self._store.control,
            manifest.n,
            manifest.sha256,
            anchored=self._stored,
        )
        return WriteResult(n=manifest.n, written=wrote or moved, repaired=tuple(self._repaired))

    def _stored(self, n: int) -> bool:
        """Tell whether the ledger holds entry `n`; a damaged entry is held."""
        try:
            return self._read_entry(n) is not None
        except ManifestError:
            return True

    def _entries(self, first: int, last: int) -> Iterable[LedgerEntry]:
        for n in range(first, last + 1):
            entry = self._read_entry(n)
            if entry is None:
                raise CheckpointUnavailableError(f"Ledger entry {n} is missing")
            yield entry

    def _rebuild(self, location: Location, ref: BlockRef) -> Block:
        """Rebuild a damaged block version from its predecessor and the entries between.

        The predecessor is the newest manifest before the version that verifies. When that
        predates the current summary, or one of its blocks is damaged too, the fold starts
        from the empty state. The result
        must reproduce the recorded digest, and is stored under the key it had. A run whose
        `run.json` changed since the block was written gives another summary, so its bucket
        does not reproduce the digest; `write` then folds every entry from 1.

        Raises:
            CheckpointDamageError: The rebuilt block does not reproduce the recorded digest.
        """
        predecessor = self._store.newest_manifest(ref.version - 1) if ref.version > 1 else None
        for base in (predecessor, None):
            if base is not None and (base.n >= ref.version or not base.summary_current):
                continue
            fold = Fold(self._store, base, read_entry=self._read_entry, read_run=self._read_run)
            try:
                fold.slot(location)
                fold.fold(
                    self._entries((base.n if base else 0) + 1, ref.version), self._read_events
                )
                if location[0] == RUNS_FAMILY:
                    # A rebuild at an unmoved head may have stored summaries no entry brought.
                    fold.retry_summaries([location])
            except CheckpointDamageError:
                continue
            block = fold.content(location)
            data = encode_block(block.canonical(location)) if block is not None else b""
            if _sha(data) != ref.sha256:
                raise CheckpointDamageError(
                    f"Block {ref.key} rebuilt from the ledger does not reproduce its recorded "
                    "digest."
                )
            self._store.put(ref.key, data)
            self._repaired.append(ref.key)
            assert block is not None
            return block
        raise CheckpointDamageError(f"Block {ref.key} cannot be rebuilt")


# --- reading --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Scope:
    """The blocks and tail entries one question needs.

    Attributes:
        touching: `(group, start, end)`: the spans of `group` that meet half-open slots.
        group: The span group whose records the question lists.
        spans_only: True when the question lists span records only.
        runs: True when the question lists run records.
        time: `(start, end)`: the question lists only spans whose time bounds meet it, so a
            numbered block whose bounds miss it is not read.
    """

    touching: tuple[str, int, int] | None = None
    group: str | None = None
    spans_only: bool = False
    runs: bool = True
    time: tuple[str, str] | None = None


@dataclass(slots=True)
class LoadedState:
    """What a reader takes from a verified checkpoint.

    Attributes:
        n: The checkpoint's number.
        records: The records of the blocks the question needs, in the fold's insertion order.
        tail: The winning span-effect entries after the checkpoint the question needs.
        skipped: The span-effect entries after the checkpoint left unread.
        blocks: The blocks read.
        refs: Every block the checkpoint names.
        conditional: The numbers of the tail entries that `may_move`: the reader folds one
            only when its events write a key it holds and its attempt did not win before.
        prior: Tells whether an entry's attempt won at or before the checkpoint.
    """

    n: int
    records: dict[str, dict[str, Any]]
    tail: list[LedgerEntry]
    skipped: list[LedgerEntry] = field(default_factory=list)
    blocks: frozenset[Location] = frozenset()
    refs: frozenset[Location] = frozenset()
    conditional: frozenset[int] = frozenset()
    prior: _PriorWinners | None = None

    def folds(
        self, entry: LedgerEntry, events: Iterable[Mapping[str, Any]], held: Mapping[str, Any]
    ) -> bool:
        """Tell whether the reader folds tail entry `entry`, whose events are `events`."""
        if entry.n not in self.conditional:
            return True
        if not writes_a_held_key(events, held):
            return False
        return self.prior is None or not self.prior.won(entry)


def load_state(
    store: CheckpointStore,
    *,
    head: int,
    hint: Hint | None,
    read_entry: ReadEntry,
    scope: Scope,
    base: Manifest | None = None,
) -> LoadedState | None:
    """Load what `scope` needs from the checkpoint at or before `head`; None to replay instead.

    `base` is that checkpoint when the caller read it already. Returns None when no
    checkpoint verifies, its blocks mean something else (`Manifest.summary_current`), or a
    block or tail entry it needs is unreadable. A missing or damaged checkpoint never means
    "no span".
    """
    try:
        base = base if base is not None else store.base(head, hint)
        if base is None:
            return None
        if not base.summary_current:
            _log.info("Checkpoint %d predates the current summary; the question replays", base.n)
            return None
        blocks, extents = _scope_blocks(store, base, scope)
        records = _merged(blocks)
        runs = {record_run(record) for record in records.values()} if scope.touching else set()
        prior = _PriorWinners(store, base, blocks)
        skipped: list[LedgerEntry] = []
        conditional: set[int] = set()
        tail = _tail(base, head, read_entry, scope, extents, runs, prior, skipped, conditional)
    except CheckpointDamageError as exc:
        _log.warning("Checkpoint not used; the question replays the ledger: %s", exc)
        return None
    return LoadedState(
        n=base.n,
        records=records,
        tail=tail,
        skipped=skipped,
        blocks=frozenset(blocks),
        refs=frozenset(base.refs),
        conditional=frozenset(conditional),
        prior=prior,
    )


def touching_closed(
    records: Mapping[str, Mapping[str, Any]],
    touching: tuple[str, int, int],
    skipped: Iterable[LedgerEntry],
    loaded: LoadedState | None = None,
) -> bool:
    """Tell whether a touching question read everything that decides its spans.

    Its spans are the records of the group whose slots meet the window; their whole
    extent decides them. An unread entry whose footprint meets that extent may trim,
    overwrite or move one of them, and so may an unread checkpoint block that meets it.
    Then the question reads the whole group. Slots that do not parse close nothing.
    """
    group, start, end = touching
    extent: list[list[int]] = []
    for record in records.values():
        meta = record.get("meta")
        if record.get("type") != "span" or not isinstance(meta, dict) or meta.get("group") != group:
            continue
        payload = record.get("span")
        try:
            ranges = normalize_index_ranges(
                payload.get("time_index_ranges") if isinstance(payload, dict) else None
            )
        except (TypeError, ValueError):
            return False
        if any(first < end and last >= start for first, last in ranges):
            extent.extend(ranges)
    extent = normalize_index_ranges(extent)
    for entry in skipped:
        if any(entry.touches(group, first, last + 1) for first, last in extent):
            return False
    if loaded is None:
        return True
    family = group_family(group)
    for location in loaded.refs - loaded.blocks:
        bounds = _block_range(location[1]) if location[0] == family else None
        if bounds is not None and any(
            first <= bounds[1] and last >= bounds[0] for first, last in extent
        ):
            return False
    return True


@dataclass(frozen=True, slots=True)
class Summary:
    """What the manifest and the tail tell a question without reading a block.

    Attributes:
        manifest: The checkpoint's manifest.
        needed: True when a tail entry may change what the question asks; it reads blocks.
        failed: True when a tail entry may leave a failed run with spans (`may_hold_failed_spans`).
    """

    manifest: Manifest
    needed: bool
    failed: bool


def load_summary(
    *,
    head: int,
    base: Manifest | None,
    read_entry: ReadEntry,
    scope: Scope,
    store: CheckpointStore | None = None,
) -> Summary | None:
    """Read the tail after checkpoint `base` up to `head`; None when it cannot answer.

    A tail entry counts as needed whether or not it takes effect, so a fast answer never
    rests on the fold of the tail. None when there is no checkpoint, an entry is missing, or
    a `~runs` bucket the failed count reads is damaged. Without `store`, a tail `failed` or
    `abandon` entry whose run's other attempts are unknown counts as failed.
    """
    if base is None:
        return None
    needed = failed = False
    attempts: dict[str, dict[str, int]] = {}
    try:
        for n in range(base.n + 1, head + 1):
            entry = read_entry(n)
            if entry is None:
                _log.warning(
                    "Ledger entry %d after the checkpoint is missing; the question replays", n
                )
                return None
            failed = failed or _tail_counts_as_failed(entry, base, store, read_entry, attempts)
            if entry.is_terminal:
                own = NO_ATTEMPT if entry.attempt is None else entry.attempt
                attempts.setdefault(entry.run_id, {}).setdefault(own, n)
            needed = needed or (
                entry.puts_spans_in_effect
                and (entry_needed(entry, scope) or may_move(entry, scope))
            )
    except CheckpointDamageError as exc:
        _log.warning("Checkpoint not used; the question reads the history: %s", exc)
        return None
    return Summary(manifest=base, needed=needed, failed=failed)


def _tail_counts_as_failed(
    entry: LedgerEntry,
    base: Manifest,
    store: CheckpointStore | None,
    read_entry: ReadEntry,
    attempts: Mapping[str, Mapping[str, int]],
) -> bool:
    """Apply `may_hold_failed_spans` to a tail entry.

    The run's other attempts are its terminal tail entries before `entry` and the winners in
    the base's `~runs` bucket of the run. The bucket is read only for a `failed` or `abandon`
    entry that names no group.

    Raises:
        CheckpointDamageError: The run's bucket is damaged.
    """
    if failed_with_spans(entry):
        return True
    if entry.kind not in (LedgerKind.FAILED, LedgerKind.ABANDON):
        return False
    if store is None:
        return True
    own = NO_ATTEMPT if entry.attempt is None else entry.attempt
    others = [n for attempt, n in attempts.get(entry.run_id, {}).items() if attempt != own]
    bucket = store.read_bucket(base.refs, (RUNS_FAMILY, bucket_of(f"run_{entry.run_id}")))
    others += [n for attempt, n in bucket.winners.get(entry.run_id, {}).items() if attempt != own]

    def kind_of(n: int) -> LedgerKind | None:
        try:
            found = read_entry(n)
        except ManifestError:
            return None
        return None if found is None else found.kind

    return may_hold_failed_spans(entry, others, kind_of)


@dataclass(frozen=True, slots=True)
class RunBuckets:
    """The runs that a checkpoint's `~runs` buckets hold.

    Attributes:
        summaries: The `RunSummary` of each run that has one.
        winners: Per run, the winning terminal entry of each attempt; `NO_ATTEMPT` stands
            for an entry without attempt.
    """

    summaries: dict[str, RunSummary]
    winners: dict[str, dict[str, int]]


def read_run_buckets(store: CheckpointStore, base: Manifest) -> RunBuckets:
    """Read every `~runs` bucket that checkpoint `base` names, one call each.

    Raises:
        CheckpointDamageError: A bucket is missing or damaged.
    """
    summaries: dict[str, RunSummary] = {}
    winners: dict[str, dict[str, int]] = {}
    for location, ref in sorted(base.refs.items()):
        if location[0] != RUNS_FAMILY:
            continue
        block = store.read_block(ref, location)
        winners.update(block.winners)
        summaries.update(
            (run_id, RunSummary.parse(document)) for run_id, document in block.summaries.items()
        )
    return RunBuckets(summaries=summaries, winners=winners)


def group_cover(manifest: Manifest, family: str) -> tuple[tuple[int, int], ...]:
    """Return the merged half-open slots the listed spans of one group family cover."""
    pairs = [
        [first, stop - 1]
        for (f, _), ref in manifest.refs.items()
        if f == family
        for first, stop in ref.slots
    ]
    return tuple((first, last + 1) for first, last in normalize_index_ranges(pairs))


def _scope_blocks(
    store: CheckpointStore, base: Manifest, scope: Scope
) -> tuple[dict[Location, Block], list[list[int]]]:
    """The blocks `scope` needs, and for a touching question the extents of the records found.

    A touching question reads the blocks of its slots. It then reads the blocks of the whole
    extent of every record there that meets its slots. A span that overwrites part of such a
    record sits in the blocks of that part.
    """
    refs = base.refs
    if scope.touching is not None:
        group, start, end = scope.touching
        family = group_family(group)
        wanted = {(family, block) for block in blocks_meeting(start, end - 1)}
        found = _read_blocks(store, refs, wanted)
        extents: list[list[int]] = []
        for block in found.values():
            for _, record in block.records.values():
                meta = record.get("meta") if isinstance(record.get("meta"), dict) else {}
                slots = _record_slots(record, cast(dict[str, Any], meta))
                if any(first < end and last >= start for first, last in slots):
                    extents.extend(slots)
        extents = normalize_index_ranges(extents)
        more = {(family, b) for first, last in extents for b in blocks_meeting(first, last)}
        found.update(_read_blocks(store, refs, more - set(found)))
        return found, extents
    if scope.group is not None:
        family = group_family(scope.group)
        wanted = {loc for loc in refs if loc[0] == family and _meets_time(loc, refs, scope.time)}
        if scope.runs and not scope.spans_only:
            wanted |= {loc for loc in refs if loc[0] == RUNS_FAMILY}
        return _read_blocks(store, refs, wanted), []
    wanted = {loc for loc in refs if is_group_family(loc[0]) and _meets_time(loc, refs, scope.time)}
    if not scope.spans_only:
        wanted |= {loc for loc in refs if loc[0] == OTHER_FAMILY}
        if scope.runs:
            wanted |= {loc for loc in refs if loc[0] == RUNS_FAMILY}
    return _read_blocks(store, refs, wanted), []


def _meets_time(
    location: Location, refs: Mapping[Location, BlockRef], window: tuple[str, str] | None
) -> bool:
    """Tell whether a block may hold a record whose time bounds meet `window`.

    Only a numbered block with recorded bounds can be left out. It holds spans only, and
    each of them records bounds that parse, so none raises on a time filter. A window that
    does not parse meets every block.
    """
    ref = refs[location]
    if window is None or ref.time is None or _block_range(location[1]) is None:
        return True
    low, high = _parse_time(window[0]), _parse_time(window[1])
    first, last = _parse_time(ref.time[0]), _parse_time(ref.time[1])
    if low is None or high is None or first is None or last is None:
        return True
    return first <= high and last >= low


def _read_blocks(
    store: CheckpointStore, refs: Mapping[Location, BlockRef], wanted: Iterable[Location]
) -> dict[Location, Block]:
    return {loc: store.read_block(refs[loc], loc) for loc in sorted(wanted) if loc in refs}


def _merged(blocks: Mapping[Location, Block]) -> dict[str, dict[str, Any]]:
    """The records of `blocks` in insertion order; a key held twice must be held alike."""
    held: dict[str, tuple[Seq, dict[str, Any]]] = {}
    for block in blocks.values():
        for key, (seq, record) in block.records.items():
            seen = held.get(key)
            if seen is None:
                held[key] = (seq, record)
            elif seen != (seq, record):
                raise CheckpointDamageError(f"Key {key} is held unalike by two blocks")
    ordered = sorted(held.items(), key=lambda item: (item[1][0], item[0]))
    return {key: record for key, (_, record) in ordered}


def _tail(
    base: Manifest,
    head: int,
    read_entry: ReadEntry,
    scope: Scope,
    extents: list[list[int]],
    runs: set[str],
    prior: _PriorWinners,
    skipped: list[LedgerEntry],
    conditional: set[int],
) -> list[LedgerEntry]:
    """The winning span-effect tail entries `scope` needs, in number order.

    `runs` holds the runs of the records loaded for a touching question. An entry of one of
    them, or of the run of an earlier needed entry, is needed too. It may move a record of
    its own run to other slots. A needed entry whose attempt won at or before the
    checkpoint is void; `prior` reads that from the run's `~runs` bucket. Each span-effect
    entry left unread goes into `skipped`. The number of each entry `may_move` admits goes
    into `conditional`: the caller decides it.
    """
    won: set[tuple[str, str | None]] = set()
    found: list[LedgerEntry] = []
    for n in range(base.n + 1, head + 1):
        entry = read_entry(n)
        if entry is None:
            raise CheckpointDamageError(f"Ledger entry {n} after the checkpoint is missing")
        if not entry.is_terminal or entry.key in won:
            continue
        if entry.seen is not None and entry.n - entry.seen > LEDGER_WINDOW:
            continue
        # An entry that is not needed is taken as the winner unread: if its attempt won
        # before the checkpoint, every later entry of the attempt is void either way.
        won.add(entry.key)
        if not entry.puts_spans_in_effect:
            continue
        needed = entry_needed(entry, scope, extents) or (
            scope.touching is not None and entry.run_id in runs
        )
        if may_move(entry, scope):
            # Read by the caller, which folds it only when it writes a key the question
            # holds; only then does its attempt's earlier winner matter.
            found.append(entry)
            conditional.add(entry.n)
        elif not needed:
            skipped.append(entry)
        elif not prior.won(entry):
            found.append(entry)
            runs.add(entry.run_id)
    return found


class _PriorWinners:
    """The attempts that won at or before a checkpoint, read from `~runs` buckets on demand.

    A bucket the question loaded already is not read again; each other one is read once,
    with one call whether the checkpoint holds it or not (`CheckpointStore.read_bucket`).
    """

    def __init__(
        self, store: CheckpointStore, base: Manifest, loaded: Mapping[Location, Block]
    ) -> None:
        self._store = store
        self._base = base
        self._blocks: dict[Location, Block | None] = dict(loaded)

    def won(self, entry: LedgerEntry) -> bool:
        """Tell whether the attempt of `entry` has a winning terminal entry in the checkpoint.

        Raises:
            CheckpointDamageError: The run's bucket is damaged or missing.
        """
        location = (RUNS_FAMILY, bucket_of(f"run_{entry.run_id}"))
        if location not in self._blocks:
            self._blocks[location] = self._store.read_bucket(self._base.refs, location)
        block = self._blocks[location]
        return block is not None and block.winner(entry.key) is not None


def failed_with_spans(entry: LedgerEntry) -> bool:
    """Tell whether `entry` is a `failed` entry whose run may have recorded spans.

    A writer of the ledger layout names in the footprint the group of every span it
    recorded, so `{}` means none. The upgrade numbers an old failed run with `{}` whatever
    its segments hold, so its entries count.
    """
    if entry.kind is not LedgerKind.FAILED:
        return False
    return entry.footprint != {} or entry.op.startswith(_UPGRADE_OP_PREFIX)


def may_hold_failed_spans(
    entry: LedgerEntry,
    others: Iterable[int],
    kind_of: Callable[[int], LedgerKind | None],
) -> bool:
    """Tell whether winning entry `entry` may leave a failed run whose directory holds spans.

    `others` are the numbers of the run's winning entries of other attempts; `kind_of` reads
    one's kind, None when unknown. A run's directory holds every attempt's segments, and the
    history read lists their spans for the run. So a `failed` entry counts when another attempt
    won too. An `abandon` entry counts when another attempt failed: a sweep can number the
    abandon of an old attempt after its successor failed.
    """
    if failed_with_spans(entry):
        return True
    if entry.kind not in (LedgerKind.FAILED, LedgerKind.ABANDON):
        return False
    numbers = list(others)
    if entry.kind is LedgerKind.FAILED:
        return bool(numbers)
    return any(kind_of(n) in (LedgerKind.FAILED, None) for n in numbers)


def entry_needed(entry: LedgerEntry, scope: Scope, extents: Iterable[Iterable[int]] = ()) -> bool:
    """Tell whether an entry can change what `scope` asks for, from its footprint alone.

    A touching question needs an entry whose footprint meets its slots or the `extents` of
    the records it found. A span question about one group needs an entry that names it;
    one that names only other groups may still move a key out of it (`may_move`). Any other
    span question needs an entry whose footprint is unknown or names a group. A question
    that lists run records needs every entry. One that lists other records needs as well an
    entry that may hold such a record (`LedgerEntry.other` not False).
    """
    if scope.touching is not None:
        group, start, end = scope.touching
        return entry.touches(group, start, end) or any(
            entry.touches(group, first, last + 1) for first, last in (tuple(p) for p in extents)
        )
    if scope.runs and not scope.spans_only:
        return True
    if entry.footprint is None:
        return True
    names = scope.group in entry.footprint if scope.group is not None else bool(entry.footprint)
    return names or (not scope.spans_only and entry.other is not False)


def may_move(entry: LedgerEntry, scope: Scope) -> bool:
    """Tell whether an entry a group question does not need may still move a key out of it.

    The footprint names only the groups an entry writes to. An upsert of a key the asked
    group holds, under another group, takes the key out of it while naming the other group.
    """
    return (
        scope.touching is None
        and scope.group is not None
        and entry.footprint is not None
        and bool(entry.footprint)
        and not entry_needed(entry, scope)
    )


def writes_a_held_key(events: Iterable[Mapping[str, Any]], held: Mapping[str, Any]) -> bool:
    """Tell whether `events` upsert or replace a key of `held`."""
    for event in events:
        record = event.get("record") if isinstance(event.get("record"), dict) else {}
        assert isinstance(record, dict)
        if str(record.get("key", "") or "") in held:
            return True
        replaced = record.get("replaced_span_keys")
        if isinstance(replaced, list) and any(str(key) in held for key in replaced):
            return True
    return False


def stale_hours(hint: Hint | None, now: float | None = None) -> float | None:
    """Return the age of a hint in hours when it is older than `STALE_HINT_S`, else None."""
    if hint is None or hint.written_at is None:
        return None
    age = (time.time() if now is None else now) - hint.written_at
    return age / 3600 if age > STALE_HINT_S else None
