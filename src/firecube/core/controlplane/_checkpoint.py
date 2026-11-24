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
A `~runs` bucket also maps a run id to the blocks of its records.

The writer of every tenth number writes the checkpoint at its number. So does a writer
that saw more than twenty entries after the checkpoint. A reader that meets a damaged hint,
manifest or block answers by the full replay. The next writer that reads a damaged block
rebuilds it from its predecessor and the entries between.
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import logging
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Final, cast
from urllib.parse import quote

from firecube.core.controlplane._event_processor import record_from_event
from firecube.core.controlplane._run_state import LEDGER_WINDOW, LedgerEntry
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
_GZIP_LEVEL: Final = 6
_MAX_BLOCKS_PER_RECORD: Final = 100_000
_CAS_RETRIES: Final = 8

Location = tuple[str, str]
"""A block: `(family, block)`."""
Seq = tuple[int, int]
"""Where a key was first inserted: the entry number and the event's index in it."""
ReadEvents = Callable[[LedgerEntry], list[dict[str, Any]]]
"""Return the events an entry puts in effect, from its frozen segments."""
ReadEntry = Callable[[int], LedgerEntry | None]
"""Return ledger entry `n`, or None when it is absent."""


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
        CheckpointUnavailableError: The record's slots meet more blocks than one record may.
    """
    key = str(record.get("key", "") or "")
    kind = record.get("type")
    meta = record.get("meta") if isinstance(record.get("meta"), dict) else {}
    assert isinstance(meta, dict)
    if kind == "run":
        return RUNS_FAMILY, (bucket_of(key),)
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


def _record_slots(record: Mapping[str, Any], meta: Mapping[str, Any]) -> list[list[int]]:
    payload = record.get("span")
    ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
    return normalize_index_ranges([*_pairs(ranges), *_pairs(meta.get("overwrites_index_ranges"))])


def _pairs(value: Any) -> list[Any]:
    return list(value) if isinstance(value, list) else []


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
    return bool(record) and record.get("type") == "span" and record.get("status") == "active"  # type: ignore[union-attr]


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
        plugins: The active span records per plugin.
        active_spans: Their total.
        raw: Its stored bytes.
    """

    n: int
    refs: dict[Location, BlockRef]
    groups: dict[str, str]
    plugins: dict[str, int]
    active_spans: int
    raw: bytes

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
) -> bytes:
    """Return the stored bytes of a manifest; they follow from the arguments alone."""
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
    except (AssertionError, ValueError, TypeError, KeyError, AttributeError) as exc:
        raise CheckpointDamageError(f"The manifest of checkpoint {n} is damaged: {exc}") from exc
    return Manifest(
        n=n,
        refs=refs,
        groups=groups,
        plugins=plugins,
        active_spans=active,
        raw=bytes(raw),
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


@dataclass(slots=True)
class Block:
    """The content of one block.

    Attributes:
        records: Each key with where it was first inserted and its record.
        where: In a `~runs` bucket, the blocks that hold group records of each run.
        winners: In a `~runs` bucket, per run, the winning terminal entry of each attempt
            that has one. `NO_ATTEMPT` stands for an entry without attempt.
    """

    records: dict[str, tuple[Seq, dict[str, Any]]] = field(default_factory=dict)
    where: dict[str, set[Location]] = field(default_factory=dict)
    winners: dict[str, dict[str, int]] = field(default_factory=dict)

    def is_empty(self) -> bool:
        """True when the block holds nothing."""
        return not self.records and not any(self.where.values()) and not self.winners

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
        return _dumps(document, sort=True)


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
    except (AssertionError, ValueError, TypeError, KeyError, OSError, EOFError) as exc:
        raise CheckpointDamageError(f"Block {location} is damaged: {exc}") from exc
    return block


def block_cover(location: Location, block: Block) -> tuple[tuple[int, int], ...]:
    """Return the merged half-open slots the active spans of a numbered block cover in it.

    Readers leave out the overwritten slots of a later active span of another run, and so
    does this. Such a span sits in every block its overwritten slots meet.
    """
    bounds = _block_range(location[1])
    if bounds is None:
        return ()
    spans = sorted(
        (
            (float(rec.get("timestamp", 0.0) or 0.0), key, rec)
            for key, (_, rec) in block.records.items()
            if _is_active_span(rec)
        ),
        key=lambda item: (item[0], item[1]),
    )
    clip = [list(bounds)]
    covered: list[list[int]] = []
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

    def put_manifest(self, n: int, data: bytes) -> bytes:
        """Store the manifest of checkpoint `n` and return the bytes that stand there.

        A stored manifest that verifies is kept, whoever wrote it; one that does not is
        replaced by compare-and-swap.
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
                parse_manifest(stored, n)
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

    Blocks are read when an effect needs them. An upsert reads the blocks of its record, and
    for a run's own record the blocks the run's where map names. A replacement reads the
    blocks of its entry's footprint. Every other block stays as the base names it.
    """

    def __init__(
        self,
        store: CheckpointStore,
        base: Manifest | None,
        *,
        repair: Callable[[Location, BlockRef], Block] | None = None,
    ) -> None:
        self._store = store
        self._base = base
        self._repair = repair
        self.n = base.n if base is not None else 0
        self._slots: dict[Location, _Slot] = {}
        self._index: dict[str, frozenset[Location]] = {}
        self._groups: dict[str, str] = dict(base.groups) if base is not None else {}
        self.plugins: dict[str, int] = dict(base.plugins) if base is not None else {}
        self.active_spans = base.active_spans if base is not None else 0
        self._touched: set[Location] = set()

    # --- blocks ---------------------------------------------------------------------------

    def slot(self, location: Location) -> _Slot:
        """Return the block at `location`, read from the base the first time."""
        found = self._slots.get(location)
        if found is not None:
            return found
        ref = self._base.refs.get(location) if self._base is not None else None
        if ref is None:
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
            if self._wins(entry) and entry.puts_spans_in_effect:
                self._apply(entry, read_events(entry))
            self._settle(entry.n)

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
        """Give every block entry `n` changed the version `n`."""
        for location in self._touched:
            current = self._slots[location]
            canonical = None if current.block.is_empty() else current.block.canonical(location)
            if canonical != current.canonical:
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
        family = next(iter(new))[0]
        own = is_group_family(family) and record_run(record) == entry.run_id
        if own:
            candidates.extend(sorted(self._where(record_run(record))))
        found = self._find(key, candidates)
        if found is None and is_group_family(family) and not own:
            found = self._find(key, sorted(self._where(record_run(record))))
        if found is None:
            self._place(key, seq, None, record, frozenset(), entry)
            return
        first, current, old = found
        self._place(key, first, current, record, old, entry)

    def _find(
        self, key: str, candidates: Iterable[Location]
    ) -> tuple[Seq, dict[str, Any], frozenset[Location]] | None:
        """Find the stored copy of `key`: the index first, then the candidate blocks in order."""
        for location in [*self._index.get(key, ()), *candidates]:
            held = self.slot(location).block.records.get(key)
            if held is not None:
                return held[0], held[1], self._index.get(key, locations_of(held[1]))
        return None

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
        self._count(before, -1)
        self._count(record, +1)

    def _count(self, record: Mapping[str, Any] | None, delta: int) -> None:
        if record is None or not _is_active_span(record):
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
        """Return the manifest of the folded checkpoint and the stored bytes of each new block."""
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
    """

    def __init__(
        self, store: CheckpointStore, *, read_entry: ReadEntry, read_events: ReadEvents
    ) -> None:
        self._store = store
        self._read_entry = read_entry
        self._read_events = read_events
        self._repaired: list[str] = []

    def write(self, target: int, *, hint: Hint | None, verify: bool) -> WriteResult:
        """Write the checkpoint at `target`; with `verify` read and repair every block it names.

        `hint` is the hint as `Ledger.head` verified it, or None. A hint at or past `target`
        ends an unverified write: the hint only moves forward.

        Raises:
            CheckpointUnavailableError: An entry from the base to `target` is missing.
            CheckpointDamageError: A damaged block cannot be rebuilt to its recorded digest.
        """
        if target < 1:
            return WriteResult(n=hint.n if hint else 0, written=False)
        if not verify and hint is not None and hint.n >= target:
            return WriteResult(n=hint.n, written=False)
        base = self._store.base(target, hint)
        if base is not None and base.n == target:
            return self._finish(base, verify=verify)
        fold = Fold(self._store, base, repair=self._rebuild)
        fold.fold(self._entries((base.n if base else 0) + 1, target), self._read_events)
        manifest, objects = fold.result()
        for key, data in sorted(objects.items()):
            self._store.put(key, data)
        stored = self._store.put_manifest(target, manifest)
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
        or one of its blocks is damaged too, the fold starts from the empty state. The result
        must reproduce the recorded digest, and is stored under the key it had.

        Raises:
            CheckpointDamageError: The rebuilt block does not reproduce the recorded digest.
        """
        predecessor = self._store.newest_manifest(ref.version - 1) if ref.version > 1 else None
        for base in (predecessor, None):
            if base is not None and base.n >= ref.version:
                continue
            fold = Fold(self._store, base)
            try:
                fold.slot(location)
                fold.fold(
                    self._entries((base.n if base else 0) + 1, ref.version), self._read_events
                )
            except CheckpointDamageError:
                continue
            block = fold.content(location)
            data = encode_block(block.canonical(location)) if block is not None else b""
            if _sha(data) != ref.sha256:
                raise CheckpointDamageError(
                    f"Block {ref.key} rebuilt from the ledger does not reproduce its recorded "
                    "digest; write a new checkpoint after the next entry."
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
    """

    touching: tuple[str, int, int] | None = None
    group: str | None = None
    spans_only: bool = False
    runs: bool = True


@dataclass(slots=True)
class LoadedState:
    """What a reader takes from a verified checkpoint.

    Attributes:
        n: The checkpoint's number.
        records: The records of the blocks the question needs, in the fold's insertion order.
        tail: The winning span-effect entries after the checkpoint the question needs.
    """

    n: int
    records: dict[str, dict[str, Any]]
    tail: list[LedgerEntry]


def load_state(
    store: CheckpointStore,
    *,
    head: int,
    hint: Hint | None,
    read_entry: ReadEntry,
    scope: Scope,
) -> LoadedState | None:
    """Load what `scope` needs from the checkpoint at or before `head`; None to replay instead.

    Returns None when no checkpoint verifies, or a block or tail entry it needs is unreadable.
    A missing or damaged checkpoint never means "no span".
    """
    try:
        base = store.base(head, hint)
        if base is None:
            return None
        blocks, extents = _scope_blocks(store, base, scope)
        records = _merged(blocks)
        runs = {record_run(record) for record in records.values()} if scope.touching else set()
        prior = _PriorWinners(store, base, blocks)
        tail = _tail(base, head, read_entry, scope, extents, runs, prior)
    except CheckpointDamageError as exc:
        _log.warning("Checkpoint not used; the question replays the ledger: %s", exc)
        return None
    return LoadedState(n=base.n, records=records, tail=tail)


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
        wanted = {loc for loc in refs if loc[0] == family}
        if scope.runs and not scope.spans_only:
            wanted |= {loc for loc in refs if loc[0] == RUNS_FAMILY}
        return _read_blocks(store, refs, wanted), []
    wanted = {loc for loc in refs if is_group_family(loc[0])}
    if not scope.spans_only:
        wanted |= {loc for loc in refs if loc[0] == OTHER_FAMILY}
        if scope.runs:
            wanted |= {loc for loc in refs if loc[0] == RUNS_FAMILY}
    return _read_blocks(store, refs, wanted), []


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
) -> list[LedgerEntry]:
    """The winning span-effect tail entries `scope` needs, in number order.

    `runs` holds the runs of the records loaded for a touching question. An entry of one of
    them, or of the run of an earlier needed entry, is needed too. It may move a record of
    its own run to other slots. A needed entry whose attempt won at or before the
    checkpoint is void; `prior` reads that from the run's `~runs` bucket.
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
        if needed and not prior.won(entry):
            found.append(entry)
            runs.add(entry.run_id)
    return found


class _PriorWinners:
    """The attempts that won at or before a checkpoint, read from `~runs` buckets on demand.

    A bucket the question loaded already is not read again; each other one is read once.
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
            ref = self._base.refs.get(location)
            self._blocks[location] = None if ref is None else self._store.read_block(ref, location)
        block = self._blocks[location]
        return block is not None and block.winner(entry.key) is not None


def entry_needed(entry: LedgerEntry, scope: Scope, extents: Iterable[Iterable[int]] = ()) -> bool:
    """Tell whether an entry can change what `scope` asks for, from its footprint alone.

    A touching question needs an entry whose footprint meets its slots or the `extents` of
    the records it found. A span question about one group needs an entry that names it. Any
    other span question needs an entry whose footprint is unknown or names a group.
    """
    if scope.touching is not None:
        group, start, end = scope.touching
        return entry.touches(group, start, end) or any(
            entry.touches(group, first, last + 1) for first, last in (tuple(p) for p in extents)
        )
    if scope.spans_only:
        if entry.footprint is None:
            return True
        return scope.group in entry.footprint if scope.group is not None else bool(entry.footprint)
    return True


def stale_hours(hint: Hint | None, now: float | None = None) -> float | None:
    """Return the age of a hint in hours when it is older than `STALE_HINT_S`, else None."""
    if hint is None or hint.written_at is None:
        return None
    age = (time.time() if now is None else now) - hint.written_at
    return age / 3600 if age > STALE_HINT_S else None
