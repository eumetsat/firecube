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
"""

from __future__ import annotations

import json
import logging
from collections.abc import Coroutine
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import numpy as np
import zarr
from zarr.storage import LocalStore

from firecube.core.storage.uri import StorageUri
from firecube.core.zarr._zarr_compat import sync
from firecube.core.zarr.guard.chunk_geometry import chunk_index_to_region
from firecube.core.zarr.guard.metadata_authority import (
    MetadataAuthority,
    MetadataAuthorityError,
    publish_document_if_absent,
    update_document,
)
from firecube.ingestor.errors import SeedingFailedError, StagedMetadataError

if TYPE_CHECKING:
    from firecube.core.storage.session import StorageSession

log = logging.getLogger(__name__)

_CONTROL_PLANE_DIR = ".firecube"
_GROUP_METADATA_NAMES = frozenset({"zarr.json", ".zgroup"})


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
