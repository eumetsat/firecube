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

"""Metadata seeding for staged-write mode.

When firecube writes through a local temp store before publishing to
the final target (staged mode), the temp store starts empty and has no
Zarr metadata.  This module copies zarr.json files from the existing
final target into the temp store so that ``append_time_groups()`` reads
the correct write cursor and shape — preventing metadata corruption where
temp-store shape overwrites the cumulative target shape.

Best-effort for fresh ingests (no final target yet); strict (raises
``StagedMetadataError``) when resuming into an existing target.

With a metadata authority (DirectZarr), every ``zarr.json`` document written
into the workspace is put under it, serialised per node with the run's other
metadata changes: a group or array document only where the workspace holds
none, decided under the node lock (`publish_document_if_absent`), so a
document a concurrent batch's writer created or changed is never reverted;
the root document is replaced when it differs from the seeded bytes, as without
an authority (`update_document`).
A refused authority (`MetadataAuthorityError`) always propagates, in strict
and best-effort mode alike, and leaves no document or directory behind.
Without one, the documents are written as plain files. Coordinate chunks are
object copies either way.

`merge_stored_cells` is the DirectZarr counterpart of `seed_touched_data_chunks`
at promotion: it copies the target's stored cells into the workspace units a
run wrote only in part, and returns the validator of each target object it read.
"""

from __future__ import annotations

import json
import logging
import math
from collections.abc import Coroutine, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import numpy as np
import zarr
from zarr.buffer import default_buffer_prototype
from zarr.storage import LocalStore, MemoryStore, StorePath

from firecube.core.storage.uri import StorageUri
from firecube.core.zarr._zarr_compat import sync
from firecube.core.zarr.guard._unit_locks import _store_identity
from firecube.core.zarr.guard.chunk_geometry import (
    Bounds,
    chunk_index_to_region,
    incompletely_written_units,
    unit_bounds,
    units_touched,
)
from firecube.core.zarr.guard.guarded_write import guarded_write, unit_store_key
from firecube.core.zarr.guard.metadata_authority import (
    MetadataAuthority,
    MetadataAuthorityError,
    publish_document_if_absent,
    update_document,
)
from firecube.core.zarr.guard.unit_ownership import (
    StagedSlotWrite,
    WriteFootprint,
    stored_write_unit,
    target_outgrows_unit,
)
from firecube.ingestor.errors import SeedingFailedError, StagedMetadataError

if TYPE_CHECKING:
    from firecube.core.storage.session import StorageSession

log = logging.getLogger(__name__)

_CONTROL_PLANE_DIR = ".firecube"
_GROUP_METADATA_NAMES = frozenset({"zarr.json", ".zgroup"})

LISTED_KEYS = 10
"""Most object keys a refusal lists for the leftovers of an unfinished promotion."""

MAX_MERGED_UNIT_BYTES = 1 << 30
"""Largest decoded unit, in bytes, whose stored cells a staged run merges before promotion.

Measured, the decode alone peaked at about 2.5 times the decoded unit. A merge
holds more than the decode, the workspace cells and the encode included, so the
bound is conservative by design. The merged unit is published as one conditional
PUT, and S3 caps a single PUT at 5 GiB. A larger unit keeps the "written only in
part" refusal, which names this bound.
"""


@dataclass
class StoredCellsMerge:
    """What `merge_stored_cells` did to the workspace units a staged run wrote only in part.

    Attributes:
        validators: ``{object key: validator}`` of each merged unit: the
            validator of the target object the merge read, ``None`` when the
            target held no object at that read.
        notes: Per ``group/array`` path, why units of it were left unmerged,
            for the refusal to name.
    """

    validators: dict[str, str | None] = field(default_factory=dict)
    notes: dict[str, str] = field(default_factory=dict)


def merge_stored_cells(
    *,
    workspace_uri: str,
    touched: Sequence[StagedSlotWrite],
    written: Sequence[StagedSlotWrite],
    target_uri: StorageUri,
    filesystem: Any,
    target_store: Any,
    write_empty_chunks: bool,
) -> StoredCellsMerge:
    """Write the target's stored cells into each workspace unit the run wrote only in part.

    Call it once the run's writes have drained and the run admits no more.
    For each such unit it reads the target object once with ``read_snapshot``
    of *filesystem* and decodes exactly those bytes. It writes the decoded
    cells outside the run's written boxes into the workspace under the unit's
    lock, and leaves the cells the target never stored at fill. The workspace's
    own cells outside the written boxes never count. A merged unit is written
    with ``write_empty_chunks`` on, so it always holds a workspace object and
    keeps the bits of every inner chunk.

    That encoding keeps the empty inner chunks of a merged shard. A merged
    shard with absent inner chunks is therefore larger than the target's
    shard, and every decoded cell has the same bits.

    Some units stay unmerged, and the caller's refusal holds for them:

    - a unit holding a touched write that never completed, such as a strided write;
    - a unit the target array reaches into past the workspace extent;
    - a unit whose decoded size exceeds `MAX_MERGED_UNIT_BYTES`;
    - every unit of an array the target encodes otherwise (`_same_encoding`);
    - a unit whose target object has no array document;
    - every unit, when *filesystem* offers no ``ConditionalWrite``.

    Args:
        workspace_uri: The local staged workspace product root.
        touched: Every slot write the run attempted.
        written: The slot writes known to have completed.
        target_uri: The target product root; keys are relative to it.
        filesystem: The target's storage filesystem.
        target_store: A zarr Store over the target, for its array metadata.
        write_empty_chunks: The setting the run's payload writes apply; the
            decode scratch follows it, the merged write does not.

    Returns:
        The validator of each merged unit and the notes on the unmerged ones.
    """
    from firecube.core.filesystem.protocol import ConditionalWrite
    from firecube.core.uris import is_remote_target, local_path_from_target

    result = StoredCellsMerge()
    if is_remote_target(workspace_uri):
        return result  # a staged workspace is local; a remote one merges nothing
    try:
        root = zarr.open_group(
            store=LocalStore(str(local_path_from_target(workspace_uri))),
            mode="r+",
            zarr_format=3,
            use_consolidated=False,
        )
    except FileNotFoundError:
        return result
    conditional = ConditionalWrite in filesystem.capabilities()
    identity = _store_identity(workspace_uri, None)
    partial_units = 0
    for path in sorted({write.array_path for write in touched}):
        arr = _get_child(root, path)
        if arr is None or arr.ndim == 0:
            continue
        shape = tuple(int(n) for n in arr.shape)
        unit_shape, unit_kind = stored_write_unit(arr)
        touched_boxes = [w.bounds(shape) for w in touched if w.array_path == path]
        written_boxes = [w.bounds(shape) for w in written if w.array_path == path]
        partial = incompletely_written_units(
            array_shape=shape, unit_shape=unit_shape, touched=touched_boxes, written=written_boxes
        )
        if not partial:
            continue
        partial_units += len(partial)
        if not conditional:
            result.notes[path] = (
                "the target's storage driver offers no conditional write, so the run cannot "
                "merge the target's stored cells into them"
            )
            continue
        completed = set(written_boxes)
        strided = {
            unit
            for box in touched_boxes
            if box not in completed
            for unit in units_touched(box, unit_shape)
        }
        candidates = [unit for unit in partial if unit not in strided]
        if not candidates:
            continue
        unit_bytes = math.prod(unit_shape) * np.dtype(arr.dtype).itemsize
        if unit_bytes > MAX_MERGED_UNIT_BYTES:  # judged before anything of the target is read
            result.notes[path] = (
                f"{len(candidates)} such {unit_kind}(s) hold {unit_bytes} bytes decoded, above "
                f"the merge bound MAX_MERGED_UNIT_BYTES of {MAX_MERGED_UNIT_BYTES} bytes, so "
                "the run does not merge the target's stored cells into them"
            )
            continue
        target_arr = _target_array(target_store, path)
        if target_arr is not None and not _same_encoding(target_arr, arr):
            result.notes[path] = (
                "the target array stores its units in another layout than the workspace "
                "array (dtype, chunks, shards, codecs, chunk key encoding or fill value), so "
                "the run does not merge the target's stored cells into them"
            )
            continue
        orphaned: list[str] = []
        for unit in candidates:
            if (
                target_arr is not None
                and target_arr.ndim == arr.ndim
                and target_outgrows_unit(unit, unit_shape, shape, target_arr.shape)
            ):
                continue
            key = unit_store_key(arr, unit)
            merged, validator = _merge_unit(
                arr,
                unit,
                key,
                written_boxes,
                target_arr=target_arr,
                target_uri=target_uri,
                filesystem=filesystem,
                store=identity,
                write_empty_chunks=write_empty_chunks,
            )
            if not merged:
                orphaned.append(key)
                continue
            result.validators[key] = validator
        if orphaned:
            nested = _holds_group_metadata(filesystem, target_uri.join(path))
            result.notes[path] = _orphaned_objects_note(path, orphaned, nested=nested)
    if partial_units:
        log.info(
            "staged promotion: merged the target's stored cells into %d of %d unit(s) "
            "the run wrote only in part",
            len(result.validators),
            partial_units,
        )
    return result


def _orphaned_objects_note(path: str, keys: Sequence[str], *, nested: bool) -> str:
    """Explain data objects of array *path* that the target stores without its array document.

    The note names the array, the key prefix and at most `LISTED_KEYS` keys with the total.
    It advises deleting the whole prefix only when *nested* is false.
    """
    shown = sorted(keys)[:LISTED_KEYS]
    listed = ", ".join(f"'{key}'" for key in shown)
    more = f" (the first {len(shown)} of them)" if len(shown) < len(keys) else ""
    head = (
        f"the target holds {len(keys)} data object(s) of the array '{path}' but no array "
        f"document for it: a staged promotion that did not finish published them, and the run "
        f"does not merge their stored cells. They lie under the key prefix '{path}/': {listed}"
        f"{more}. No reader can read objects of an array without its document, "
    )
    if nested:
        return head + (
            f"but the prefix '{path}/' also holds the documents of another array or group, "
            f"so do not delete it as a whole: delete only the {len(keys)} data object(s) of "
            f"'{path}' and keep the other documents and their objects, to let the run be "
            "promoted again"
        )
    return head + (
        f"so deleting everything under '{path}/' in the target lets the run be promoted again"
    )


def _target_array(target_store: Any, path: str) -> Any | None:
    """The target array at *path*, read-only; ``None`` when the target holds none."""
    try:
        return zarr.open_array(store=target_store, path=path, mode="r", zarr_format=3)
    except FileNotFoundError:
        return None


_LAYOUT_FREE_FIELDS = frozenset({"shape", "attributes", "dimension_names"})


def _same_encoding(target_arr: Any, arr: Any) -> bool:
    """Tell whether two arrays encode a unit's cells into the same bytes.

    Every metadata field but shape, attributes and dimension names must agree:
    dtype, chunk grid, chunk key encoding, codecs with their inner chunks and
    index location, fill value and storage transformers.
    """

    def fields(array: Any) -> dict[str, Any]:
        document = array.metadata.to_dict()
        return {key: value for key, value in document.items() if key not in _LAYOUT_FREE_FIELDS}

    return fields(target_arr) == fields(arr)


def _merge_unit(
    arr: Any,
    unit: tuple[int, ...],
    key: str,
    written_boxes: Sequence[Bounds],
    *,
    target_arr: Any | None,
    target_uri: StorageUri,
    filesystem: Any,
    store: str,
    write_empty_chunks: bool,
) -> tuple[bool, str | None]:
    """Merge one unit; return whether it merged and the validator of the target object read.

    The target object is read once. Its bytes are decoded through a scratch
    array, never read again from the target, so the cells and the validator
    are of one generation. A target without an object starts the unit from
    fill, never from a workspace object. A target object whose array document
    is missing leaves the unit unmerged; the caller has checked the encoding.

    The run's written boxes are copied over those cells, and the whole unit is
    written with ``write_empty_chunks`` on: the unit always holds an object,
    and an inner chunk the fill test passes, such as NaNs of other bits, keeps
    its bits.
    """
    shape = tuple(int(n) for n in arr.shape)
    unit_shape, _ = stored_write_unit(arr)
    bounds = unit_bounds(unit, unit_shape, shape)
    region = tuple(slice(start, stop) for start, stop in bounds)
    unit_cells = tuple(stop - start for start, stop in bounds)
    try:
        payload, validator = filesystem.read_snapshot(target_uri.join(key))
    except FileNotFoundError:
        payload, validator = None, None
    if payload is None:
        stored = np.full(unit_cells, arr.metadata.fill_value, dtype=np.dtype(arr.dtype))
    elif target_arr is None:
        return False, None
    else:
        stored = _decode_unit(target_arr.metadata, unit_cells, bytes(payload), write_empty_chunks)
        payload = None  # the captured bytes are decoded; drop them before the next read
    cells = _overlay_written_cells(stored, np.asarray(arr[region]), bounds, written_boxes)
    guarded_write(
        arr, WriteFootprint(arr.path, bounds), region, cells, store=store, write_empty_chunks=True
    )
    return True, validator


def _overlay_written_cells(
    stored: np.ndarray, run_cells: np.ndarray, bounds: Bounds, written_boxes: Sequence[Bounds]
) -> np.ndarray:
    """Copy the cells of *run_cells* inside the written boxes onto *stored*; return *stored*.

    Both arrays hold the cells of the unit whose array cells are *bounds*.
    """
    for box in written_boxes:
        part = tuple(
            (max(b0, u0), min(b1, u1)) for (b0, b1), (u0, u1) in zip(box, bounds, strict=True)
        )
        if all(start < stop for start, stop in part):
            local = tuple(
                slice(start - origin, stop - origin)
                for (start, stop), (origin, _) in zip(part, bounds, strict=True)
            )
            stored[local] = run_cells[local]
    return stored


def _decode_unit(
    metadata: Any, shape: tuple[int, ...], payload: bytes, write_empty_chunks: bool
) -> np.ndarray:
    """Decode *payload*, one stored unit's object, into its cells of *shape*.

    The scratch array has *metadata* reshaped to the unit and lives in a
    private in-memory store, so no other object is read.
    """
    store = MemoryStore()
    scratch = zarr.Array(
        zarr.AsyncArray(
            metadata=metadata.update_attributes({}).update_shape(shape),
            store_path=StorePath(store, ""),
            config={"write_empty_chunks": write_empty_chunks},
        )
    )
    scratch_key = scratch.metadata.encode_chunk_key((0,) * len(shape))
    sync(store.set(scratch_key, default_buffer_prototype().buffer.from_bytes(payload)))
    return np.array(scratch[...])


def seed_touched_data_chunks(
    *,
    temp_store_uri: str,
    final_target_uri: str,
    touched_chunks: dict[str, dict[str, list[tuple[int, ...]]]],
    session: StorageSession,
) -> None:
    """Seed data-array chunks from the final target into the workspace store.

    For each (group, array, chunk_index_tuple) in touched_chunks:
    - Detect whether the array is sharded (check zarr array metadata for shard codec).
    - Resolve the write-unit: SHARD for sharded arrays, CHUNK for non-sharded.
    - Deduplicate: multiple touched chunks in the same shard → one write-unit entry.
    - Check workspace store for write-unit key existence via Store.contains().
    - If EXISTS → skip (already seeded or written by a prior batch; re-seeding would clobber).
    - If NOT exists → copy write-unit region from final target to workspace via zarr API.

    All-or-abort: on any copy failure, delete workspace root via session.fs().rm()
    and raise SeedingFailedError.

    Stateless: no cache parameter. The workspace store IS the cache.
    Correct across batches within one run and on retry.
    Runs under the per-(product, group) append claim opened by build_claim_closure_for_append.
    """
    from firecube.core.uris import storage_uri_from_target

    ws_handle = session.zarr.create_store(uri=storage_uri_from_target(temp_store_uri), mode="a")
    ws_root = zarr.open_group(
        **ws_handle.zarr_kwargs(), mode="a", zarr_format=3, use_consolidated=False
    )
    try:
        target_handle = session.zarr.create_store(
            uri=storage_uri_from_target(final_target_uri), mode="r"
        )
        target_root = zarr.open_group(
            **target_handle.zarr_kwargs(),
            mode="r",
            zarr_format=3,
            use_consolidated=False,
        )
    except FileNotFoundError:
        return

    try:
        for group_name, arrays in touched_chunks.items():
            if (
                _get_child(ws_root, group_name) is None
                or _get_child(target_root, group_name) is None
            ):
                continue

            for array_name, chunk_indices in arrays.items():
                if not chunk_indices:
                    continue
                # A group object keeps its own consolidated snapshot: read each array by
                # its full path from the live root.
                array_path = "/".join(part for part in (group_name.strip("/"), array_name) if part)
                ws_arr = _get_child(ws_root, array_path)
                target_arr = _get_child(target_root, array_path)
                if ws_arr is None or target_arr is None:
                    continue

                chunk_shape = _chunk_shape(ws_arr)
                write_unit_shape = _write_unit_shape(ws_arr)
                array_shape = tuple(int(i) for i in ws_arr.shape)
                write_unit_indices = {
                    _chunk_idx_to_write_unit_idx(chunk_idx, chunk_shape, write_unit_shape)
                    for chunk_idx in chunk_indices
                }

                for write_unit_idx in sorted(write_unit_indices):
                    if _write_unit_exists(ws_arr, write_unit_idx):
                        log.debug(
                            "Skipping seed for write-unit %s/%s/%s — already in workspace",
                            group_name,
                            array_name,
                            write_unit_idx,
                        )
                        continue
                    region = _write_unit_region(write_unit_idx, write_unit_shape, array_shape)
                    try:
                        ws_arr[region] = np.asarray(target_arr[region])
                    except Exception as exc:
                        _delete_workspace(session=session, temp_store_uri=temp_store_uri)
                        raise SeedingFailedError(
                            f"Failed to seed {group_name}/{array_name} write-unit {write_unit_idx}: {exc}"
                        ) from exc
    except SeedingFailedError:
        raise
    except Exception as exc:
        _delete_workspace(session=session, temp_store_uri=temp_store_uri)
        raise SeedingFailedError(f"Failed to seed touched data chunks: {exc}") from exc


def _get_child(parent: Any, name: str) -> Any | None:
    try:
        if name not in parent:
            return None
        return parent[name]
    except KeyError:
        return None


def _is_sharded(arr: zarr.Array) -> bool:
    """Return True if the zarr array uses a sharding codec."""
    return getattr(arr, "shards", None) is not None


def _chunk_shape(arr: zarr.Array) -> tuple[int, ...]:
    chunks = getattr(arr.metadata, "chunks", None)
    if chunks is None:
        chunks = arr.chunks
    return tuple(int(i) for i in chunks)


def _shard_shape(arr: zarr.Array) -> tuple[int, ...]:
    """Return the shard shape for a sharded array."""
    shards = getattr(arr, "shards", None)
    if shards is not None:
        return tuple(int(i) for i in shards)
    metadata_shards = getattr(arr.metadata, "shards", None)
    if metadata_shards is not None:
        return tuple(int(i) for i in metadata_shards)
    return tuple(int(i) for i in arr.chunks)


def _write_unit_shape(arr: zarr.Array) -> tuple[int, ...]:
    """Return the write-unit shape: shard shape for sharded, chunk shape for non-sharded."""
    if _is_sharded(arr):
        return _shard_shape(arr)
    return tuple(int(i) for i in arr.chunks)


def _chunk_idx_to_write_unit_idx(
    chunk_idx: tuple[int, ...],
    chunk_shape: tuple[int, ...],
    write_unit_shape: tuple[int, ...],
) -> tuple[int, ...]:
    """Map a chunk index to the enclosing write-unit index."""
    return tuple(
        (chunk_idx[i] * chunk_shape[i]) // write_unit_shape[i] for i in range(len(chunk_idx))
    )


def _write_unit_region(
    wu_idx: tuple[int, ...],
    wu_shape: tuple[int, ...],
    array_shape: tuple[int, ...],
) -> tuple[slice, ...]:
    """Return the slice tuple for a write-unit region."""
    return chunk_index_to_region(wu_idx, wu_shape, array_shape)


def _write_unit_exists(arr: zarr.Array, write_unit_idx: tuple[int, ...]) -> bool:
    key = _write_unit_store_key(arr, write_unit_idx)
    store = arr.store
    exists = getattr(store, "exists", None)
    if callable(exists):
        return bool(sync(cast(Coroutine[Any, Any, bool], exists(key))))
    raise RuntimeError(
        f"Store {type(store).__name__!r} does not expose async exists; "
        "cannot verify write-unit existence"
    )


def _write_unit_store_key(arr: zarr.Array, write_unit_idx: tuple[int, ...]) -> str:
    metadata = cast(Any, arr.metadata)
    encoding = metadata.chunk_key_encoding
    encode_chunk_key = getattr(encoding, "encode_chunk_key", None)
    if callable(encode_chunk_key):
        chunk_key = str(encode_chunk_key(write_unit_idx))
    else:
        separator = str(getattr(encoding, "separator", "/"))
        chunk_key = f"c{separator}{separator.join(str(i) for i in write_unit_idx)}"
    prefix = f"{arr.path}/" if arr.path else ""
    return f"{prefix}{chunk_key}"


def _delete_workspace(*, session: StorageSession, temp_store_uri: str) -> None:
    from firecube.core.uris import is_remote_target, local_path_from_target

    try:
        if is_remote_target(temp_store_uri):
            uri = StorageUri.parse(temp_store_uri)
        else:
            uri = StorageUri.from_local_path(local_path_from_target(temp_store_uri))
        session.fs().rm(uri, recursive=True)
    except Exception:
        log.warning("Failed to delete workspace after data seeding failure", exc_info=True)


def seed_staged_store_metadata(
    *,
    temp_store_uri: str,
    final_target_uri: str,
    groups: list[str] | None = None,
    strict: bool = True,
    session: StorageSession,
    coordinate_arrays: list[str] | None = None,
    authority: MetadataAuthority | None = None,
) -> dict[str, Any]:
    """Copy zarr.json metadata files (and optionally named coordinate-array chunks) from final_target_uri into temp_store_uri.

    Seeds the temp store with correct shape/dimension metadata so that
    append_time_groups() starts write_cursor at the right position. By
    default copies only zarr.json files (metadata).

    When ``coordinate_arrays`` is a non-empty list of coord-array names,
    also copies the chunk payloads of those arrays in every discovered
    group that contains them. Used by the runtime hook to seed the
    workspace timestamp coordinate so that plugin value-based
    timestamp resolvers see real values instead of NaT on staged
    re-ingest. Coordinate arrays missing in a group are tolerated (no-op).
    Never copies data-array chunks.

    All metadata reads from the final target use the driver-correct
    ``session.fs()`` filesystem; ``session`` is REQUIRED.

    When ``strict=True`` (default), unexpected exceptions are wrapped as
    ``StagedMetadataError`` so callers that catch ``StagedMetadataError``
    propagate hard failures while ``except Exception`` debug-suppressors do
    not silently swallow them.

    ``coordinate_arrays=None`` and ``coordinate_arrays=[]`` are
    semantically identical and both preserve exact legacy metadata-only
    behavior.

    With ``authority``, every ``zarr.json`` written into the workspace goes
    through it (a ``PROCESS_LOCAL`` authority over the workspace store, for a
    DirectZarr run); group and array documents are put only where none
    exists, decided under the node lock. A refusal raises
    `MetadataAuthorityError` whatever ``strict`` is, and the refused document
    is not written. ``None`` writes the documents as plain files.

    Returns {group: {"seeded": bool, "files": int, "coordinates": set[str]}}.
    ``coordinates`` holds the ``group/array`` path of each named coordinate
    array whose chunk the workspace holds, copied now or found there already.
    """
    if groups is None:
        groups = _discover_zarr_groups(session, final_target_uri)

    results: dict[str, Any] = {}
    if coordinate_arrays:
        _seed_root_metadata(
            session=session,
            temp_store_uri=temp_store_uri,
            final_target_uri=final_target_uri,
            strict=strict,
            authority=authority,
        )

    for group in groups:
        results[group] = {"seeded": False, "files": 0, "coordinates": set()}
        try:
            _seed_group_via_session(
                session=session,
                temp_store_uri=temp_store_uri,
                final_target_uri=final_target_uri,
                group=group,
                strict=strict,
                results=results,
                coordinate_arrays=coordinate_arrays,
                authority=authority,
            )

            if results[group]["files"] > 0:
                results[group]["seeded"] = True
                log.debug(
                    "Seeded %d %s for group %s",
                    results[group]["files"],
                    "metadata + coord files" if coordinate_arrays else "zarr.json files",
                    group,
                )
        except (StagedMetadataError, MetadataAuthorityError):
            raise
        # Boundary: strict mode wraps any failure as StagedMetadataError (docstring contract).
        except Exception as e:
            if strict:
                raise StagedMetadataError(
                    f"Staged metadata seeding failed unexpectedly for group {group}: {e}"
                ) from e
            log.warning("Staged metadata seeding skipped for group %s: %s", group, e)

    return results


def _seed_root_metadata(
    *,
    session: StorageSession,
    temp_store_uri: str,
    final_target_uri: str,
    strict: bool,
    authority: MetadataAuthority | None = None,
) -> None:
    """Copy root Zarr group metadata needed for handle-based reads of seeded groups."""
    from firecube.core.uris import is_remote_target, local_path_from_target

    fs = session.fs()
    if is_remote_target(final_target_uri):
        final_uri = StorageUri.parse(final_target_uri)
    else:
        final_uri = StorageUri.from_local_path(local_path_from_target(final_target_uri))

    temp_root = local_path_from_target(temp_store_uri)
    for name in ("zarr.json", ".zgroup"):
        src_uri = final_uri.join(name)
        if not fs.exists(src_uri):
            continue
        dst_path = temp_root / name
        try:
            if authority is None or name != "zarr.json":
                dst_path.parent.mkdir(parents=True, exist_ok=True)
            with fs.open(src_uri, "rb") as fh:
                raw = fh.read()
            if name == "zarr.json":
                # Replaced when it differs, as without an authority: a root the
                # writer created empty differs and takes the target's root metadata.
                _write_document(
                    dst_path, raw, temp_root=temp_root, key=name, authority=authority, replace=True
                )
            else:
                dst_path.write_bytes(raw)
        except MetadataAuthorityError:
            raise
        # Boundary: strict mode wraps any failure as StagedMetadataError (docstring contract).
        except Exception as e:
            if strict:
                raise StagedMetadataError(
                    f"Failed to seed staged root metadata {src_uri.to_str()} -> {dst_path}: {e}"
                ) from e
            log.warning("Failed to seed staged root metadata %s: %s", src_uri.to_str(), e)


def _discover_zarr_groups(session: StorageSession, uri: str) -> list[str]:
    """Discover top-level Zarr groups under ``uri`` from existing metadata."""
    from firecube.core.uris import is_remote_target, local_path_from_target

    fs = session.fs()
    if is_remote_target(uri):
        final_uri = StorageUri.parse(uri)
    else:
        final_uri = StorageUri.from_local_path(local_path_from_target(uri))

    if not fs.exists(final_uri):
        return []

    groups: set[str] = set()
    for name, is_dir in _list_level(fs, final_uri, skip_control_plane=True):
        if is_dir and _holds_group_metadata(fs, final_uri.join(name)):
            groups.add(name)

    return sorted(groups)


def _list_level(fs: Any, uri: StorageUri, *, skip_control_plane: bool) -> list[tuple[str, bool]]:
    """List one directory level under ``uri`` as ``(name, is_directory)`` pairs.

    With ``skip_control_plane`` the product-local ``.firecube`` entry is dropped
    from the result, so nothing beneath it is listed or reached.
    """
    level: list[tuple[str, bool]] = []
    for entry in fs.ls(uri, detail=True, refresh=True):
        name = str(entry["name"]).rstrip("/").rpartition("/")[2]
        if not name or (skip_control_plane and name == _CONTROL_PLANE_DIR):
            continue
        level.append((name, entry.get("type") == "directory"))
    return level


def _holds_group_metadata(fs: Any, uri: StorageUri) -> bool:
    """Return True when a ``zarr.json`` or ``.zgroup`` file sits at or below ``uri``."""
    level = _list_level(fs, uri, skip_control_plane=False)
    if any(not is_dir and name in _GROUP_METADATA_NAMES for name, is_dir in level):
        return True
    return any(is_dir and _holds_group_metadata(fs, uri.join(name)) for name, is_dir in level)


def _find_payload(fs: Any, uri: StorageUri, *, skip_control_plane: bool) -> list[StorageUri]:
    """Return every file below ``uri`` with recursive listings.

    With ``skip_control_plane`` the root is listed once, its ``.firecube`` entry
    is dropped, and each remaining directory gets one recursive listing.
    """
    if not skip_control_plane:
        return fs.find(uri)
    files: list[StorageUri] = []
    for name, is_dir in _list_level(fs, uri, skip_control_plane=True):
        child = uri.join(name)
        if is_dir:
            files.extend(fs.find(child))
        else:
            files.append(child)
    return files


def _is_coordinate_chunk(path: str, coords: list[str] | None) -> bool:
    """Return True if ``path`` is a chunk file under a named coord array.

    Uses path-segment matching: splits on "/" and looks for the exact
    sequence ``<coord>/c`` where ``<coord>`` is in ``coords``. Returns
    False for the coord's ``zarr.json`` (already covered by the
    metadata filter) and for arrays whose names contain a coord name
    as a substring (e.g. ``timestamp_bounds`` for ``["timestamp"]``).

    Args:
        path: The entry path relative to or under the group root.
              Trailing slashes are stripped.
        coords: Coordinate array names to match (exact path segments).
                ``None`` and ``[]`` always return False (legacy mode).

    Examples:
        _is_coordinate_chunk("data/timestamp/c/0", ["timestamp"]) -> True
        _is_coordinate_chunk("data/timestamp/c/0/0", ["timestamp"]) -> True
        _is_coordinate_chunk("data/timestamp/zarr.json", ["timestamp"]) -> False
        _is_coordinate_chunk("data/timestamp_bounds/c/0", ["timestamp"]) -> False
        _is_coordinate_chunk("data/val/c/0", ["timestamp"]) -> False
        _is_coordinate_chunk("data/timestamp/c/0", []) -> False
        _is_coordinate_chunk("data/timestamp/c/0", None) -> False
    """
    return _chunk_coordinate(path, coords) is not None


def _chunk_coordinate(path: str, coords: list[str] | None) -> str | None:
    """Return the coordinate array path holding the chunk at ``path``, or ``None``.

    Matches as `_is_coordinate_chunk` does: ``"data/timestamp/c/0"`` gives
    ``"data/timestamp"``.
    """
    if not coords:
        return None
    parts = path.rstrip("/").split("/")
    for i in range(len(parts) - 2):
        if parts[i] in coords and parts[i + 1] == "c":
            return "/".join(parts[: i + 1])
    return None


def _is_in_flight_write(path: str) -> bool:
    """True for a temporary that a concurrent writer has not yet renamed into place.

    Covers firecube's reserved publication temporaries and zarr ``LocalStore``'s
    ``<key>.<uuid>.partial`` files. Under a coordinate's ``c/`` prefix either
    would otherwise match ``_is_coordinate_chunk``, be seeded into the
    workspace and published back to the target as a stray object.
    """
    from firecube.core.filesystem.publication import is_publication_temp

    return is_publication_temp(path) or path.rstrip("/").endswith(".partial")


def _seed_group_via_session(
    *,
    session: StorageSession,
    temp_store_uri: str,
    final_target_uri: str,
    group: str,
    strict: bool,
    results: dict[str, Any],
    coordinate_arrays: list[str] | None = None,
    authority: MetadataAuthority | None = None,
) -> None:
    from firecube.core.uris import is_remote_target, local_path_from_target

    fs = session.fs()
    if is_remote_target(final_target_uri):
        final_uri = StorageUri.parse(final_target_uri)
    else:
        final_uri = StorageUri.from_local_path(local_path_from_target(final_target_uri))
    group_uri = final_uri.join(group.strip("/"))

    if not fs.exists(group_uri):
        return  # Fresh ingest — no final target yet

    all_entries = _find_payload(fs, group_uri, skip_control_plane=not group.strip("/"))
    final_root = final_uri.path.rstrip("/")
    files_to_copy = [
        entry
        for entry in all_entries
        if not _is_in_flight_write(entry.path)
        and (
            entry.path.endswith("zarr.json")
            or _is_coordinate_chunk(
                entry.path[len(final_root) + 1 :]
                if entry.path.startswith(f"{final_root}/")
                else entry.path.lstrip("/"),
                coordinate_arrays,
            )
        )
    ]
    if not files_to_copy:
        return

    temp_root = local_path_from_target(temp_store_uri)
    for src_uri in files_to_copy:
        rel = (
            src_uri.path[len(final_root) + 1 :]
            if src_uri.path.startswith(f"{final_root}/")
            else src_uri.path.lstrip("/")
        )
        dst_path = temp_root / rel
        coordinate = _chunk_coordinate(rel, coordinate_arrays)
        if dst_path.exists():
            results[group]["files"] += 1
            if coordinate is not None:
                results[group]["coordinates"].add(coordinate)
            continue
        try:
            # Under an authority the store creates a document's directory
            # once the put is admitted, so a refusal leaves none behind.
            if authority is None or not rel.endswith("zarr.json"):
                dst_path.parent.mkdir(parents=True, exist_ok=True)
            with fs.open(src_uri, "rb") as fh:
                raw = fh.read()
            if rel.endswith("zarr.json"):
                payload = json.loads(raw)
                if payload.get("node_type") == "array":
                    attrs = payload.get("attributes")
                    if isinstance(attrs, dict):
                        # RUN-STATE attrs (stripped on seed): only ``firecube_static_written``
                        # today. If a second run-state reserved attr is added later, refactor
                        # _reserved_attrs.py into RESERVED_SHAPE_ATTRS (kept on seed) vs
                        # RESERVED_RUN_STATE_ATTRS (stripped on seed) and switch this strip
                        # from a literal key to a set membership check.
                        # SHAPE attrs (preserved on seed) include ``firecube_preallocated``,
                        # ``firecube_coord_managed``, ``firecube_consolidated_at``, and
                        # ``firecube_group_identity_hash``: they encode contract shape
                        # negotiated at preallocate time and MUST survive staged seeding so
                        # ingest startup can verify per-group identity on the temp store.
                        attrs.pop("firecube_static_written", None)
                _write_document(
                    dst_path,
                    json.dumps(payload).encode(),
                    temp_root=temp_root,
                    key=rel,
                    authority=authority,
                    replace=False,
                )
            else:
                dst_path.write_bytes(raw)
            results[group]["files"] += 1
            if coordinate is not None:
                results[group]["coordinates"].add(coordinate)
        except MetadataAuthorityError:
            raise
        except Exception as e:
            if strict:
                raise StagedMetadataError(
                    f"Failed to seed staged metadata {src_uri.to_str()} -> {dst_path}: {e}"
                ) from e
            log.warning("Failed to seed staged metadata %s: %s", src_uri.to_str(), e)


def _write_document(
    dst_path: Path,
    data: bytes,
    *,
    temp_root: Path,
    key: str,
    authority: MetadataAuthority | None,
    replace: bool,
) -> None:
    """Write one seeded ``zarr.json``: under *authority* when there is one, else as a file.

    *key* is the document's key in the workspace store rooted at *temp_root*
    (``dst_path`` is that key's file). Under an authority, ``replace=False``
    puts the document only if the workspace still holds none when the node
    lock is held: the caller's earlier absence check is only a shortcut.
    ``replace=True`` writes only when the stored bytes differ from *data*.
    """
    if authority is None:
        if replace and dst_path.is_file() and dst_path.read_bytes() == data:
            return
        dst_path.write_bytes(data)
        return
    if replace:
        update_document(authority, LocalStore(temp_root), key, lambda _current: data)
    else:
        publish_document_if_absent(authority, LocalStore(temp_root), key, data)
