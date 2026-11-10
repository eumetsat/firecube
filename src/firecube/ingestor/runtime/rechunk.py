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

"""Copy a Zarr product into a new Zarr product in another layout, as one recorded run.

`rechunk_product` reads a released source under its exclusive maintenance claim and
writes a fresh target: the payload first, then every metadata document, the root last.
The target is Zarr v3, or a Zarr v2 export whose documents `rechunk_v2` plans.
It then compares the whole target with the source bit for bit, checks the source
against its release, and writes a completeness record last. The source is never
written. A journal in the target, written before the first payload write, lets an
interrupted run resume.
"""

from __future__ import annotations

import asyncio
import functools
import itertools
import json
import math
import posixpath
import re
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, cast

import numpy as np

from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    MAINTENANCE_OP_MIGRATE,
    PRODUCT_LABEL_FILENAME,
    RUN_JOURNAL_FILENAME,
    RUNS_DIRNAME,
    canonical_json_bytes,
    exclusive_maintenance_domain,
)
from firecube.core.errors import (
    CommandName,
    ConfigurationError,
    ControlPlaneCorruptionError,
    FirecubeError,
    ManifestError,
    Message,
    Param,
    ProductLabelMissingError,
    ProductUnderMaintenanceError,
)
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.crosswalk import CrosswalkRefusedError, to_v3
from firecube.core.zarr.layout import (
    SCRATCH_CODECS,
    ArrayDescription,
    ArrayPlan,
    Hours,
    LayoutProfile,
    LayoutRefusal,
    LayoutRefusedError,
    RechunkPlan,
    ResolvedArrayLayout,
    ResolvedLayout,
    Strategy,
    plan_rechunk,
    region_units,
    resolve_layout,
    unit_count,
    unit_grid,
    unit_region,
    worker_of,
    worker_units,
)
from firecube.core.zarr.metadata_documents import (
    ABSENT,
    MetadataDocument,
    MetadataDocumentKind,
    NodeView,
    build_consolidated_image,
    metadata_document_digest,
    parse_node_document,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.claims import ClaimHandle
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.controlplane.types import Inventory
    from firecube.core.product.open import Product
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.session import StorageSession
    from firecube.core.zarr.strict_compare import StoredLayout
    from firecube.ingestor.types.context import ExecutionParams

__all__ = [
    "COMPLETENESS_PREFIX",
    "RECHUNK_RUN_PREFIX",
    "SCRATCH_SUFFIX",
    "RechunkRefusedError",
    "RechunkResult",
    "RechunkVerificationError",
    "rechunk_product",
]

RECHUNK_RUN_PREFIX: Final = "rechunk-"
"""The prefix of every rechunk run id; migrate history and release bindings use other prefixes."""

COMPLETENESS_PREFIX: Final = "rechunked-"
"""The prefix of the journal slot that holds a target's completeness record."""

SCRATCH_SUFFIX: Final = ".rechunk-scratch"
"""Appended to the target URI to name the default scratch location of a two-stage copy."""

JOURNAL_SCHEMA_VERSION: Final = "v1"
_PLAN_KIND: Final = "zarr-rechunk"
_COMPLETE_KIND: Final = "zarr-rechunk-complete"
_AFTER_TRIGGER: Final = "rechunk-after"
_RUN_KIND: Final = "rechunk"
_DIGEST_PREFIX: Final = "sha256:"
_V3_NODE: Final = "zarr.json"
_V2_GROUP: Final = ".zgroup"
_V2_ARRAY: Final = ".zarray"
_V2_ATTRS: Final = ".zattrs"
_V2_IMAGE: Final = ".zmetadata"
_CONSOLIDATED_KEY: Final = "consolidated_metadata"
_SHARDING: Final = "sharding_indexed"
_GUARANTEE_INVENTORY: Final = "inventory"
_GUARANTEE_VERSIONS: Final = "versions"
# Release retention kinds (release_retention.py) and the guarantee each gives.
_KIND_INVENTORY: Final = "inventory"
_KIND_ZIP: Final = "zip"
_KIND_VERSIONS: Final = "s3-versions"
_JOURNALED: Final = "journaled"
_V3_KINDS: Final = frozenset(
    {MetadataDocumentKind.V3_GROUP, MetadataDocumentKind.V3_ARRAY, MetadataDocumentKind.V3_UNPARSED}
)
_V2_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V2_GROUP,
        MetadataDocumentKind.V2_ARRAY,
        MetadataDocumentKind.V2_ATTRS,
        MetadataDocumentKind.V2_CONSOLIDATED,
    }
)


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class RechunkRefusedError(FirecubeError):
    """The source or the target refuses the rechunk; the refusal writes nothing to the source.

    Attributes:
        paths: The store-relative paths the refusal names.
    """

    def __init__(self, message: str, *, paths: tuple[str, ...] = ()) -> None:
        self.paths = paths
        super().__init__(message)


class RechunkVerificationError(RechunkRefusedError):
    """The target differs from the source, or the source left its release; no record is written.

    Attributes:
        details: One sentence per difference, in path order.
    """

    def __init__(self, message: str, *, details: tuple[str, ...]) -> None:
        self.details = details
        super().__init__(message)


@dataclass(frozen=True)
class RechunkResult:
    """What `rechunk_product` did.

    Attributes:
        outcome: `"rechunked"`, `"already-complete"` when the target holds this copy and
            its completeness record, or `"dry-run"`.
        run_id: The run that wrote or completed the target, or `None` for a dry run.
        target_uri: The target product URI.
        product: The target's product label.
        source_release: The source release the copy reads.
        source_snapshot: The snapshot that release names.
        guarantee: `"inventory"` or `"versions"`: how the source is held to its release.
        layout_digest: The resolved-layout digest of the target.
        plan: The copy plan.
        resumed_from: The interrupted or failed run whose journal the run carried on, or `None`.
        after_snapshot: The target snapshot taken after verification, or `None`.
        completeness_record: The store-relative path of the completeness record, or `None`.
    """

    outcome: Literal["rechunked", "already-complete", "dry-run"]
    run_id: str | None
    target_uri: str
    product: str
    source_release: str
    source_snapshot: str
    guarantee: str
    layout_digest: str
    plan: RechunkPlan
    resumed_from: str | None = None
    after_snapshot: str | None = None
    completeness_record: str | None = None


# --- the source ---------------------------------------------------------------------


@dataclass(frozen=True)
class _SourceArray:
    """One source array: its parsed node, its read document bytes and its description."""

    path: str
    view: NodeView
    documents: Mapping[str, bytes]
    description: ArrayDescription
    v3_document: Mapping[str, Any]
    every_chunk: bool


@dataclass(frozen=True)
class _Source:
    zarr_format: int
    groups: Mapping[str, Mapping[str, Any]]
    group_images: frozenset[str]
    arrays: Mapping[str, _SourceArray]


def _is_control(path: str) -> bool:
    return path.split("/", 1)[0] == CONTROL_DIRNAME


def _zarr_documents(documents: Iterable[MetadataDocument]) -> list[MetadataDocument]:
    return [document for document in documents if not _is_control(document.path)]


def _depth_order(node: str) -> tuple[int, int, str]:
    """Sort key: deeper nodes first, the root last."""
    return (0 if node else 1, -node.count("/"), node)


def _sizes(value: Any, label: str, path: str) -> tuple[int, ...]:
    if not isinstance(value, list) or not all(
        isinstance(item, int) and not isinstance(item, bool) for item in value
    ):
        raise RechunkRefusedError(
            Message(
                "The Zarr array {array_path!r} has no regular {label} the copy can read.",
                array_path=path,
                label=label,
            ),
            paths=(path,),
        )
    return tuple(value)


def _stored_layout_of(path: str, document: Mapping[str, Any]) -> dict[str, Any]:
    """Return chunks, shards and codecs of a v3 array document; refuse another grid."""
    grid = document.get("chunk_grid")
    configuration = grid.get("configuration") if isinstance(grid, dict) else None
    if (
        not isinstance(grid, dict)
        or grid.get("name") != "regular"
        or not isinstance(configuration, dict)
    ):
        raise RechunkRefusedError(
            Message(
                "The Zarr array {array_path!r} has no regular chunk grid; a rechunk reads "
                "regular grids only.",
                array_path=path,
            ),
            paths=(path,),
        )
    outer = _sizes(configuration.get("chunk_shape"), "chunk shape", path)
    if document.get("storage_transformers") not in (None, []):
        raise RechunkRefusedError(
            Message(
                "The Zarr array {array_path!r} declares storage transformers, which a rechunk "
                "does not read.",
                array_path=path,
            ),
            paths=(path,),
        )
    codecs = document.get("codecs")
    chain = list(codecs) if isinstance(codecs, list) else []
    first = chain[0] if chain else None
    if isinstance(first, dict) and first.get("name") == _SHARDING and len(chain) == 1:
        sharding = first.get("configuration")
        sharding = sharding if isinstance(sharding, dict) else {}
        inner = _sizes(sharding.get("chunk_shape"), "inner chunk shape", path)
        inner_codecs = sharding.get("codecs")
        return {
            "chunks": inner,
            "shards": outer,
            "codecs": tuple(inner_codecs) if isinstance(inner_codecs, list) else None,
        }
    return {"chunks": outer, "shards": None, "codecs": tuple(chain) if chain else None}


def _v2_nodes(documents: Sequence[MetadataDocument]) -> dict[str, dict[str, MetadataDocument]]:
    nodes: dict[str, dict[str, MetadataDocument]] = {}
    for document in documents:
        node, name = posixpath.dirname(document.path), posixpath.basename(document.path)
        nodes.setdefault(node, {})[name] = document
    return nodes


def _unreadable(path: str, error: BaseException) -> RechunkRefusedError:
    return RechunkRefusedError(
        Message(
            "The Zarr document {document} cannot be read: {error}", document=path, error=str(error)
        ),
        paths=(path,),
    )


def _read_source(documents: Sequence[MetadataDocument]) -> _Source:
    """Parse the source's Zarr documents in their one format; refuse a dual or empty store.

    Raises:
        RechunkRefusedError: The store holds both formats or none, a document does not
            parse, or an array has no regular grid.
        CrosswalkRefusedError: A v2 node has no v3 form.
    """
    zarr_documents = _zarr_documents(documents)
    v3 = [document for document in zarr_documents if document.kind in _V3_KINDS]
    v2 = [document for document in zarr_documents if document.kind in _V2_KINDS]
    if v3 and v2:
        raise RechunkRefusedError(
            Message(
                "The source holds both Zarr v3 and v2 metadata, for example {v3_path} and "
                "{v2_path}; finish or undo its upgrade before the rechunk.",
                v3_path=v3[0].path,
                v2_path=v2[0].path,
            ),
            paths=(v3[0].path, v2[0].path),
        )
    if v3:
        return _read_v3_source(v3)
    if v2:
        return _read_v2_source(v2)
    raise RechunkRefusedError(Message("The source holds no Zarr metadata document."))


def _describe(
    path: str, view: NodeView, document: Mapping[str, Any], handle_dtype: str
) -> ArrayDescription:
    stored = _stored_layout_of(path, document)
    shape = _sizes(document.get("shape"), "shape", path)
    names = document.get("dimension_names")
    dimension_names = (
        tuple(names)
        if isinstance(names, list) and all(isinstance(name, str) for name in names)
        else None
    )
    return ArrayDescription(
        path=path,
        shape=shape,
        dtype=handle_dtype,
        dimension_names=dimension_names,
        chunks=stored["chunks"],
        shards=stored["shards"],
        codecs=stored["codecs"],
    )


def _read_v3_source(documents: Sequence[MetadataDocument]) -> _Source:
    groups: dict[str, Mapping[str, Any]] = {}
    images: set[str] = set()
    arrays: dict[str, _SourceArray] = {}
    for document in documents:
        node = posixpath.dirname(document.path)
        if document.kind == MetadataDocumentKind.V3_UNPARSED:
            raise _unreadable(document.path, ValueError("not a v3 node document"))
        try:
            view = parse_node_document(document)
        except (ValueError, RecursionError) as exc:
            raise _unreadable(document.path, exc) from exc
        content = dict(view.document)
        if view.node_type == "group":
            groups[node] = content
            if content.get(_CONSOLIDATED_KEY) is not None:
                images.add(node)
            continue
        raws = {_V3_NODE: document.raw}
        arrays[node] = _SourceArray(
            path=node,
            view=view,
            documents=raws,
            description=_describe(node, view, content, _handle_dtype(raws, 3)),
            v3_document=content,
            every_chunk=False,
        )
    if "" not in groups and "" not in arrays:
        raise RechunkRefusedError(Message("The source has no root zarr.json."))
    return _Source(zarr_format=3, groups=groups, group_images=frozenset(images), arrays=arrays)


def _read_v2_source(documents: Sequence[MetadataDocument]) -> _Source:
    nodes = _v2_nodes(documents)
    if "" not in nodes:
        raise RechunkRefusedError(Message("The source has no root .zgroup or .zarray."))
    groups: dict[str, Mapping[str, Any]] = {}
    images: set[str] = set()
    arrays: dict[str, _SourceArray] = {}
    refusals = []
    for node, names in sorted(nodes.items()):
        primary = names.get(_V2_ARRAY) or names.get(_V2_GROUP)
        if primary is None or (_V2_ARRAY in names and _V2_GROUP in names):
            listed = ", ".join(sorted(posixpath.join(node, name) for name in names))
            raise RechunkRefusedError(
                Message(
                    "The Zarr node {group!r} holds {found}, not exactly one of .zgroup and "
                    ".zarray.",
                    group=node,
                    found=listed,
                ),
                paths=tuple(sorted(posixpath.join(node, name) for name in names)),
            )
        try:
            view = parse_node_document(primary, attrs=names.get(_V2_ATTRS))
        except (ValueError, RecursionError) as exc:
            raise _unreadable(primary.path, exc) from exc
        try:
            result = to_v3(view)
        except CrosswalkRefusedError as exc:
            refusals.extend(exc.refusals)
            continue
        (content,) = (dict(value) for value in result.documents.values())
        if view.node_type == "group":
            groups[node] = content
            if node == "" and _V2_IMAGE in names:
                images.add(node)
            continue
        if _V2_IMAGE in names:
            raise RechunkRefusedError(
                Message(
                    "The Zarr array {array_path!r} holds its own consolidated image, which no "
                    "v3 document carries; delete it before the rechunk.",
                    array_path=node,
                ),
                paths=(posixpath.join(node, _V2_IMAGE),),
            )
        raws = {name: document.raw for name, document in names.items() if name != _V2_IMAGE}
        arrays[node] = _SourceArray(
            path=node,
            view=view,
            documents=raws,
            description=_describe(node, view, content, _handle_dtype(raws, 2)),
            v3_document=content,
            every_chunk=result.requires_every_chunk,
        )
    if refusals:
        raise CrosswalkRefusedError(refusals)
    return _Source(zarr_format=2, groups=groups, group_images=frozenset(images), arrays=arrays)


# --- zarr handles -------------------------------------------------------------------


def _memory_handle(documents: Mapping[str, bytes], zarr_format: int) -> Any:
    """Open an array from its documents alone, through a private in-memory store."""
    import zarr
    from zarr.buffer import default_buffer_prototype
    from zarr.storage import MemoryStore

    prototype = default_buffer_prototype()
    memory = MemoryStore(
        {name: prototype.buffer.from_bytes(raw) for name, raw in documents.items()}
    )
    return zarr.open_array(store=memory, mode="r", zarr_format=cast(Any, zarr_format))


def _handle_dtype(documents: Mapping[str, bytes], zarr_format: int) -> str:
    return np.dtype(_memory_handle(documents, zarr_format).dtype).str


def _bound_handle(documents: Mapping[str, bytes], zarr_format: int, store: Any, path: str) -> Any:
    """Return an array handle with the metadata of *documents* over *store* at *path*.

    No document is read from or written to *store*: the copy writes payload before the
    documents exist, and reads the source through the documents its release names.
    """
    from zarr.storage import StorePath

    handle = _memory_handle(documents, zarr_format)
    inner = handle.async_array
    bound = type(inner)(
        metadata=inner.metadata, store_path=StorePath(store, path), config=inner.config
    )
    return type(handle)(bound)


def _zarr_store(session: StorageSession, uri: StorageUri, *, mode: str) -> Any:
    """Open the Zarr store at *uri* through the session's driver."""
    from zarr.storage import FsspecStore

    handle = session.zarr.create_store(uri, mode=mode)
    store = handle.store
    if isinstance(store, str):
        store = FsspecStore.from_url(
            store, storage_options=handle.storage_options, read_only=mode == "r"
        )
    return store


def _pinned_store(
    store: Any, fs: Any, root: StorageUri, versions: Mapping[str, tuple[str, int]]
) -> Any:
    """Wrap *store* so every read names the version a release recorded; refuse writes.

    *versions* maps each key to its version id and recorded size. A byte range is
    clipped to that size and fetched as a ranged request, never as the whole object.
    """
    from zarr.abc.store import OffsetByteRequest, RangeByteRequest, SuffixByteRequest
    from zarr.storage import WrapperStore

    def bounds(byte_range: Any, size: int) -> tuple[int, int]:
        if isinstance(byte_range, RangeByteRequest):
            return min(byte_range.start, size), min(byte_range.end, size)
        if isinstance(byte_range, OffsetByteRequest):
            return min(byte_range.offset, size), size
        if isinstance(byte_range, SuffixByteRequest):
            return max(size - byte_range.suffix, 0), size
        raise ValueError(f"unknown byte range {byte_range!r}")

    def read(key: str, version: str, size: int, byte_range: Any) -> bytes:
        uri = root.join(key)
        if byte_range is None:
            start, stop = 0, size
            data = fs.read_version(uri, version)
        else:
            start, stop = bounds(byte_range, size)
            data = fs.read_version(uri, version, start=start, end=stop) if stop > start else b""
        if len(data) != max(stop - start, 0):
            raise OSError(
                f"{uri.to_str()} version {version!r}: bytes {start}-{stop} of the recorded "
                f"{size} came back as {len(data)} bytes"
            )
        return data

    class PinnedStore(WrapperStore[Any]):
        """Reads each key at its recorded version; a key the release lacks reads as absent."""

        async def get(self, key: str, prototype: Any, byte_range: Any = None) -> Any:
            recorded = versions.get(key)
            if recorded is None:
                return None
            version, size = recorded
            data = await asyncio.to_thread(read, key, version, size, byte_range)
            return prototype.buffer.from_bytes(data)

        async def get_partial_values(self, prototype: Any, key_ranges: Iterable[Any]) -> list[Any]:
            return [await self.get(key, prototype, byte_range) for key, byte_range in key_ranges]

        async def exists(self, key: str) -> bool:
            return key in versions

        async def set(self, key: str, value: Any) -> None:
            raise PermissionError(f"the pinned source store is read-only: {key}")

        async def delete(self, key: str) -> None:
            raise PermissionError(f"the pinned source store is read-only: {key}")

    return PinnedStore(store)


# --- the target documents ------------------------------------------------------------


def _target_array_document(source: _SourceArray, layout: ResolvedArrayLayout) -> dict[str, Any]:
    """Return the source's v3 document with the layout keys of *layout*, nothing else changed."""
    codecs: list[Any] = [_thaw(codec) for codec in layout.codecs]
    grid = list(layout.chunks)
    if layout.shards is not None:
        grid = list(layout.shards)
        codecs = [
            {
                "name": _SHARDING,
                "configuration": {
                    "chunk_shape": list(layout.chunks),
                    "codecs": codecs,
                    "index_codecs": [_thaw(codec) for codec in layout.index_codecs or ()],
                    "index_location": "end",
                },
            }
        ]
    document = dict(source.v3_document)
    document["chunk_grid"] = {"name": "regular", "configuration": {"chunk_shape": grid}}
    document["chunk_key_encoding"] = layout.chunk_key_encoding.to_json()
    document["codecs"] = codecs
    return document


def _thaw(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _thaw(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_thaw(item) for item in value]
    return value


def _dump(content: Mapping[str, Any]) -> bytes:
    return json.dumps(content, indent=2, ensure_ascii=False, allow_nan=True).encode("utf-8")


def _expected_layout(
    layout: ResolvedLayout, zarr_format: int, documents: Sequence[_Document]
) -> dict[str, StoredLayout]:
    """Return the layout each target array must have, in the strict comparison's terms.

    A v2 export's layout is the crosswalk projection of its planned ``.zarray`` documents.
    """
    from firecube.core.zarr.strict_compare import StoredLayout

    if zarr_format == 2:
        from firecube.ingestor.runtime.rechunk_v2 import v2_stored_layouts

        planned = {item.path: item.data for item in documents if item.data is not None}
        return v2_stored_layouts([array.path for array in layout.arrays], planned)
    expected: dict[str, StoredLayout] = {}
    for array in layout.arrays:
        shard_index = None
        if array.shards is not None:
            shard_index = {
                "index_codecs": [_thaw(codec) for codec in array.index_codecs or ()],
                "index_location": "end",
            }
        expected[array.path] = StoredLayout(
            zarr_format=3,
            chunks=tuple(array.chunks),
            shards=None if array.shards is None else tuple(array.shards),
            codecs=tuple(_thaw(codec) for codec in array.codecs),
            chunk_key_encoding=array.chunk_key_encoding.to_json(),
            shard_index=shard_index,
        )
    return expected


@dataclass(frozen=True)
class _Document:
    path: str
    digest: str
    data: bytes | None = None


def _plan_documents(
    source: _Source, layout: ResolvedLayout, zarr_format: int
) -> tuple[_Document, ...]:
    """Plan every target document: arrays deepest first, then groups, the root last.

    A group whose source document carries a consolidated image gets one rebuilt from
    the target documents below it. A v2 export also gets a root ``.zmetadata``.

    Raises:
        CrosswalkRefusedError: A node of a v2 export cannot cross into v2.
    """
    by_path = {array.path: array for array in layout.arrays}
    if zarr_format == 2:
        from firecube.ingestor.runtime.rechunk_v2 import plan_v2_documents

        planned = plan_v2_documents(
            {
                path: _target_array_document(array, by_path[path])
                for path, array in source.arrays.items()
            },
            source.groups,
            {*source.group_images, *(("",) if "" in source.groups else ())},
        )
        return tuple(
            _Document(path=path, digest=metadata_document_digest(data), data=data)
            for path, data in planned
        )
    created: dict[str, bytes] = {}
    for path, array in source.arrays.items():
        created[posixpath.join(path, _V3_NODE)] = _dump(
            _target_array_document(array, by_path[path])
        )
    for node, content in source.groups.items():
        document = {key: value for key, value in content.items() if key != _CONSOLIDATED_KEY}
        if _CONSOLIDATED_KEY in content and node not in source.group_images:
            document[_CONSOLIDATED_KEY] = content[_CONSOLIDATED_KEY]
        created[posixpath.join(node, _V3_NODE)] = _dump(document)
    for node in sorted(source.group_images, key=_depth_order):
        prefix = f"{node}/" if node else ""
        subtree = {
            path.removeprefix(prefix): data
            for path, data in created.items()
            if path.startswith(prefix)
        }
        try:
            created[posixpath.join(node, _V3_NODE)] = build_consolidated_image(subtree, 3)
        except ValueError as exc:
            raise RechunkRefusedError(
                Message(
                    "The consolidated image of {group!r} cannot be rebuilt: {error}",
                    group=node,
                    error=str(exc),
                )
            ) from exc
    arrays = sorted(source.arrays, key=_depth_order)
    groups = sorted(source.groups, key=_depth_order)
    order = [posixpath.join(node, _V3_NODE) for node in (*arrays, *groups)]
    return tuple(
        _Document(path=path, digest=metadata_document_digest(created[path]), data=created[path])
        for path in order
    )


# --- releases and guarantees --------------------------------------------------------


@dataclass(frozen=True)
class _Guarantee:
    release: str
    snapshot: str
    kind: str
    inventory_id: str
    inventory: Inventory


def _product_objects(inventory: Inventory) -> dict[str, tuple[int, str | None, str | None]]:
    control = f"{CONTROL_DIRNAME}/"
    return {
        item.key: (item.size, item.digest, item.version_id)
        for item in inventory.objects
        if not item.key.startswith(control) and not item.delete_marker
    }


def _refuse_no_guarantee(product_uri: str, detail: str | Message) -> RechunkRefusedError:
    return RechunkRefusedError(
        Message(
            "The source {product_uri} cannot be read under a stated guarantee: {detail} A "
            "rechunk reads a source whose current release records a digest inventory or "
            "object versions: run {release} with {inventory} or {retain_versions} first.",
            product_uri=product_uri,
            detail=detail,
            release=CommandName(("release", "create"), "create_release_for_product"),
            inventory=Param("inventory"),
            retain_versions=Param("retain_versions"),
        )
    )


def _guarantee(source: Product) -> _Guarantee:
    """Return the source's current release and what it holds the source to; refuse otherwise.

    Raises:
        RechunkRefusedError: No current release, a release without an inventory or object
            versions, object versions on a driver that cannot read them, or live metadata
            that differs from the release's snapshot.
    """
    from firecube.core.filesystem.protocol import ObjectVersions

    manager, label = source.manager, source.label
    product_uri = source.identity.product_uri.to_str()
    release = manager.current_release(label)
    if release is None:
        raise _refuse_no_guarantee(product_uri, "it has no current release.")
    retention = release.retention or {}
    kind = retention.get("kind")
    inventory_id = retention.get("inventory")
    if kind not in (_KIND_INVENTORY, _KIND_ZIP, _KIND_VERSIONS) or not isinstance(
        inventory_id, str
    ):
        raise _refuse_no_guarantee(
            product_uri,
            Message(
                "its current release {version!r} records no inventory.", version=release.version
            ),
        )
    guarantee = _GUARANTEE_VERSIONS if kind == _KIND_VERSIONS else _GUARANTEE_INVENTORY
    if (
        guarantee == _GUARANTEE_VERSIONS
        and ObjectVersions not in source.session.fs().capabilities()
    ):
        raise _refuse_no_guarantee(
            product_uri,
            Message(
                "its current release {version!r} records object versions, and the storage "
                "driver {driver} cannot read an object by version.",
                version=release.version,
                driver=source.session.driver.driver,
            ),
        )
    inventory = manager.read_inventory(label, inventory_id)
    _require_release_documents(manager, label, release, product_uri)
    return _Guarantee(
        release=release.version,
        snapshot=release.snapshot,
        kind=guarantee,
        inventory_id=inventory_id,
        inventory=inventory,
    )


def _require_release_documents(
    manager: ChunkManager, label: str, release: StoredRelease, product_uri: str
) -> None:
    verification = manager.verify_release(label, release.version)
    if verification.matches:
        return
    listed = sorted((*verification.added, *verification.removed, *verification.changed))
    raise RechunkRefusedError(
        Message(
            "The metadata of {product_uri} changed since its current release {version!r}, "
            "first at {document}: {count} documents differ. Create a new release with "
            "{release} before the rechunk.",
            product_uri=product_uri,
            version=release.version,
            document=listed[0],
            count=len(listed),
            release=CommandName(("release", "create"), "create_release_for_product"),
        ),
        paths=tuple(listed),
    )


def _check_guarantee(source: Product, guarantee: _Guarantee) -> tuple[str, ...]:
    """Compare the live source with its release; return one sentence per difference.

    An inventory release hashes every object outside the control plane, each in
    bounded blocks. A version release lists the bucket's versions.
    """
    recorded = _product_objects(guarantee.inventory)
    if guarantee.kind == _GUARANTEE_INVENTORY:
        live_inventory = source.manager.take_digest_inventory(source.label, control_plane=False)
        live = {key: value[:2] for key, value in _product_objects(live_inventory).items()}
        expected = {key: value[:2] for key, value in recorded.items()}
    else:
        live = _latest_versions(source)
        expected = {key: value[2] for key, value in recorded.items()}
    lost = sorted(set(expected) - set(live))
    added = sorted(set(live) - set(expected))
    changed = sorted(key for key in set(expected) & set(live) if expected[key] != live[key])
    details = [
        f"The source object {key!r} changed since release {guarantee.release!r}." for key in changed
    ]
    details += [
        f"The source object {key!r} is gone since release {guarantee.release!r}." for key in lost
    ]
    details += [
        f"The source object {key!r} was added since release {guarantee.release!r}." for key in added
    ]
    return tuple(details)


def _latest_versions(source: Product) -> dict[str, Any]:
    """Return the current version id of each source object outside the control plane."""
    from firecube.core.filesystem.publication import is_publication_temp

    fs = cast(Any, source.session.fs())
    root = source.identity.product_uri
    prefix = f"{root.path.strip('/')}/" if root.path.strip("/") else ""
    latest: dict[str, Any] = {}
    for entry in fs.list_versions(root):
        if entry.is_latest is None:
            raise RechunkVerificationError(
                Message(
                    "The version listing of {product_uri} does not say which version is current.",
                    product_uri=root.to_str(),
                ),
                details=(),
            )
        if not entry.is_latest or entry.is_delete_marker or not entry.key.startswith(prefix):
            continue
        key = entry.key[len(prefix) :]
        if _is_control(key) or is_publication_temp(key):
            continue
        latest[key] = entry.version_id
    return latest


# --- source admission ----------------------------------------------------------------


def _require_complete_source(source: Product) -> None:
    """Refuse a source that a rechunk wrote, unless it holds a completeness record it still matches.

    Raises:
        RechunkRefusedError: The source is a rechunk target without a completeness record,
            or its documents no longer match the record's digests.
    """
    manager, label = source.manager, source.label
    product_uri = source.identity.product_uri.to_str()
    if not manager.list_run_journals(label, prefix=RECHUNK_RUN_PREFIX):
        return
    records = manager.list_run_journals(label, prefix=COMPLETENESS_PREFIX)
    live = {
        document.path: document.digest
        for document in _zarr_documents(manager.enumerate_metadata_documents(label))
    }
    for record_id in records:
        record = _read_completeness(manager, label, record_id)
        if record is not None and record["documents"] == live:
            return
    raise RechunkRefusedError(
        Message(
            "The source {product_uri} was written by a rechunk that holds no completeness "
            "record matching its documents: the copy stopped before it verified, or its "
            "documents changed since. Run the rechunk that writes it again.",
            product_uri=product_uri,
        )
    )


def _read_completeness(manager: ChunkManager, label: str, record_id: str) -> dict[str, Any] | None:
    """Return completeness record *record_id* when it is whole and matches its run's journal.

    Every field must hold what the run that wrote it journaled: schema version, kind,
    record and run ids, layout digest, source, and the digest of each planned document.
    A v2 export's record holds ``zarr_format`` 2; a v3 copy's holds none, or 3.
    The after snapshot must exist and name the run and the after-snapshot trigger.
    """
    data = manager.read_run_journal(label, record_id)
    try:
        content = json.loads(data) if data is not None else None
    except ValueError:
        return None
    if not isinstance(content, dict):
        return None
    run_id = content.get("run_id")
    after = content.get("after_snapshot")
    if (
        content.get("schema_version") != JOURNAL_SCHEMA_VERSION
        or content.get("kind") != _COMPLETE_KIND
        or content.get("record_id") != record_id
        or not isinstance(run_id, str)
        or not run_id.startswith(RECHUNK_RUN_PREFIX)
        or _completeness_id(run_id) != record_id
        or not isinstance(after, str)
        or not after
    ):
        return None
    journal_data = manager.read_run_journal(label, run_id)
    if journal_data is None:
        return None
    try:
        journal = _journal_from_bytes(run_id, journal_data)
    except RechunkRefusedError:
        return None
    source = {
        "uri": journal.source_uri,
        "label": journal.source_label,
        "release": journal.release,
        "snapshot": journal.snapshot,
        "guarantee": journal.guarantee,
    }
    documents = {item.path: item.digest for item in journal.documents}
    if (
        content.get("layout_digest") != journal.layout_digest
        or content.get("source") != source
        or content.get("documents") != documents
        or content.get("zarr_format", 3) != _journal_format(journal)
    ):
        return None
    try:
        snapshot = manager.read_snapshot(label, after).record
    except (ManifestError, ControlPlaneCorruptionError):
        return None
    if (snapshot.snapshot_id, snapshot.run_id, snapshot.trigger) != (after, run_id, _AFTER_TRIGGER):
        return None
    return content


def _refuse_execution(write_mode: str | None, execution: ExecutionParams | None) -> None:
    given = [
        Message("{name}", name=Param(name))
        for name, value in (("write_mode", write_mode), ("execution", execution))
        if value is not None
    ]
    if given:
        raise ConfigurationError(
            Message(
                "A Zarr rechunk takes no {given}: it writes through its own journaled run, "
                "not through an ingest write strategy.",
                given=Message.join(" and ", given),
            )
        )


def _inside(inner: StorageUri, outer: StorageUri) -> bool:
    """Whether *inner* is *outer* or lies below it."""
    if (inner.protocol, inner.authority) != (outer.protocol, outer.authority):
        return False
    base = outer.path.rstrip("/")
    return inner.path.rstrip("/") == base or inner.path.startswith(f"{base}/")


def _real(uri: StorageUri) -> StorageUri:
    """Return a local path with the symlinks of its existing part followed; other URIs as given.

    Raises:
        ConfigurationError: The local path cannot be resolved, such as through a symlink loop.
    """
    if uri.protocol != "file":
        return uri
    try:
        return StorageUri.from_local_path(Path(uri.path).resolve())
    except (OSError, RuntimeError) as exc:
        raise ConfigurationError(
            Message(
                "The location {uri} cannot be resolved: {error}.",
                uri=uri.to_str(),
                error=_text(exc),
            )
        ) from exc


def _spelled(uri: StorageUri, real: StorageUri) -> str | Message:
    """Name *uri*, and its real path when a symlink leads elsewhere."""
    if real == uri:
        return uri.to_str()
    return Message("{uri} (real path {real})", uri=uri.to_str(), real=real.to_str())


def _enclosing_product(
    uri: StorageUri, driver: StorageDriverConfig, *, itself: bool
) -> StorageUri | None:
    """Return the nearest existing product that holds *uri*, or `None`; reads only.

    Every ancestor up to the storage root is probed for its label record. *itself*
    probes *uri* too. The probe binds the storage root, which addresses every ancestor.

    Raises:
        Exception: The driver's error when a label record is unreadable for another
            reason than its absence, such as a denied read; nothing is written.
    """
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.session import StorageSession

    root = StorageUri(protocol=uri.protocol, authority=uri.authority, path="/")
    identity = ProductIdentity.from_uri(root, format="zarr", product_name=root.to_str())
    fs = StorageSession(StorageBinding(identity=identity, driver=driver)).fs()
    if not itself:
        if uri.path == "/":
            return None
        uri = uri.parent()
    while True:
        # A strict read: only an absent record is no product; a denied or failed read raises.
        try:
            fs.read_bytes(uri.join(CONTROL_DIRNAME, PRODUCT_LABEL_FILENAME))
        except (FileNotFoundError, NotADirectoryError):
            pass
        else:
            return uri
        if uri.path == "/":
            return None
        uri = uri.parent()


def _refuse_scratch(
    scratch_uri: StorageUri,
    source_uri: StorageUri,
    target_uri: StorageUri,
    driver: StorageDriverConfig,
) -> None:
    """Refuse a scratch location that overlaps the source or lies inside a product.

    The target counts as a product, and the scratch must be on the source's storage.
    Local paths are compared by real path, so a symlink alias cannot reach a product.
    """
    if (scratch_uri.protocol, scratch_uri.authority) != (source_uri.protocol, source_uri.authority):
        raise ConfigurationError(
            Message(
                "The {scratch} location {uri} is not on the storage of the source "
                "{product_uri}; a rechunk keeps its scratch beside its source and target.",
                scratch=Param("scratch"),
                uri=scratch_uri.to_str(),
                product_uri=source_uri.to_str(),
            )
        )
    real = _real(scratch_uri)
    real_source = _real(source_uri)
    for name, place, real_place in (
        ("source", source_uri, real_source),
        ("target", target_uri, _real(target_uri)),
    ):
        if _inside(real, real_place):
            raise ConfigurationError(
                Message(
                    "The {scratch} location {uri} lies inside the {name} {place}; give a "
                    "location outside both products.",
                    scratch=Param("scratch"),
                    uri=_spelled(scratch_uri, real),
                    name=name,
                    place=place.to_str(),
                )
            )
    if _inside(real_source, real):
        raise ConfigurationError(
            Message(
                "The {scratch} location {uri} holds the source {product_uri}; give a "
                "location outside both products.",
                scratch=Param("scratch"),
                uri=_spelled(scratch_uri, real),
                product_uri=source_uri.to_str(),
            )
        )
    enclosing = _enclosing_product(real, driver, itself=True)
    if enclosing is not None:
        raise ConfigurationError(
            Message(
                "The {scratch} location {uri} lies inside the product {product_uri}; give a "
                "location outside every product.",
                scratch=Param("scratch"),
                uri=_spelled(scratch_uri, real),
                product_uri=enclosing.to_str(),
            )
        )


def _refuse_places(
    source_uri: StorageUri, target_uri: StorageUri, driver: StorageDriverConfig
) -> None:
    """Refuse a target on other storage, overlapping the source, or inside another product.

    Local paths are compared by real path, so a symlink alias cannot reach a product.
    """
    if source_uri.protocol != target_uri.protocol:
        raise ConfigurationError(
            Message(
                "The target {target} and the source {product_uri} use different storage; a "
                "rechunk writes its target on the storage of its source.",
                target=target_uri.to_str(),
                product_uri=source_uri.to_str(),
            )
        )
    real, real_source = _real(target_uri), _real(source_uri)
    if _inside(real, real_source) or _inside(real_source, real):
        raise ConfigurationError(
            Message(
                "The target {target} lies inside the source {product_uri} or holds it; a "
                "rechunk writes a new product beside its source.",
                target=_spelled(target_uri, real),
                product_uri=source_uri.to_str(),
            )
        )
    enclosing = _enclosing_product(real, driver, itself=False)
    if enclosing is not None:
        raise ConfigurationError(
            Message(
                "The target {target} lies inside the product {product_uri}; a rechunk "
                "writes a new product outside every other product.",
                target=_spelled(target_uri, real),
                product_uri=enclosing.to_str(),
            )
        )


def _require_every_chunk(fs: Any, root: StorageUri, array: _SourceArray) -> None:
    """Refuse a v2 array with a null fill that lacks a stored chunk."""
    document = array.view.document
    shape, chunks = document.get("shape"), document.get("chunks")
    if not isinstance(shape, list) or not isinstance(chunks, list):
        return
    grid = unit_grid(shape, [max(int(step), 1) for step in chunks])
    total = math.prod(grid)
    if not total:
        return
    array_uri = root.join(array.path) if array.path else root
    prefix = array_uri.path.rstrip("/") + "/"
    present = {entry.path.removeprefix(prefix) for entry in fs.find(array_uri)}
    separator = document.get("dimension_separator") or "."
    keys = (
        (separator.join(map(str, key)) for key in itertools.product(*map(range, grid)))
        if shape
        else iter(("0",))
    )
    found = sum(1 for key in keys if key in present)
    if found < total:
        raise RechunkRefusedError(
            Message(
                "The Zarr array {array_path!r} has a null v2 fill_value and lacks {missing} of "
                "{total} chunks, whose values are undefined; write every chunk of it first.",
                array_path=array.path,
                missing=total - found,
                total=total,
            ),
            paths=(array.path,),
        )


# --- the plan -----------------------------------------------------------------------


@dataclass(frozen=True)
class _Planned:
    source: _Source
    layout: ResolvedLayout
    plan: RechunkPlan
    documents: tuple[_Document, ...]
    zarr_format: int


def _plan(
    source_product: Product,
    documents: Sequence[MetadataDocument],
    profile: LayoutProfile,
    *,
    memory_budget: int,
    workers: int,
) -> _Planned:
    source = _read_source(documents)
    for array in source.arrays.values():
        if array.every_chunk:
            _require_every_chunk(
                source_product.session.fs(), source_product.identity.product_uri, array
            )
    descriptions = [array.description for array in source.arrays.values()]
    time_steps = _time_steps(source_product, source, profile)
    layout = resolve_layout(profile, descriptions, time_steps=time_steps)
    plan = plan_rechunk(layout, descriptions, memory_budget=memory_budget, workers=workers)
    return _Planned(
        source=source,
        layout=layout,
        plan=plan,
        documents=_plan_documents(source, layout, profile.zarr_format),
        zarr_format=profile.zarr_format,
    )


def _hours_dimensions(profile: LayoutProfile) -> set[str]:
    """Return the dimension names any rule of *profile* sizes in hours."""
    names: set[str] = set()
    for rule in profile.rules:
        for sizes in (rule.layout.chunks, rule.layout.shards):
            if isinstance(sizes, Mapping):
                names.update(name for name, size in sizes.items() if isinstance(size, Hours))
    return names


def _time_coordinate(source: _Source, group: str, named: Any) -> str | None:
    """Return the one time coordinate of *group*: a 1-D array named after its own dimension.

    The coordinate holds datetimes, or numbers with ``units`` and a non-Gregorian
    ``calendar``. A coordinate the record names wins; two candidates give none.
    """
    from firecube.core.time.calendar import is_gregorian_like

    if isinstance(named, str) and named:
        return named
    found = []
    for path, array in source.arrays.items():
        name = posixpath.basename(path)
        if posixpath.dirname(path) != group or array.description.dimension_names != (name,):
            continue
        attributes = array.v3_document.get("attributes")
        attributes = attributes if isinstance(attributes, Mapping) else {}
        calendar = attributes.get("calendar")
        kind = np.dtype(array.description.dtype).kind
        encoded = (
            kind in "iuf"
            and "units" in attributes
            and isinstance(calendar, str)
            and bool(calendar.strip())
            and not is_gregorian_like(calendar)
        )
        if kind == "M" or encoded:
            found.append(name)
    return found[0] if len(found) == 1 else None


def _time_steps(product: Product, source: _Source, profile: LayoutProfile) -> dict[str, int]:
    """Return the seconds per step of each dimension the profile sizes in hours, where described.

    A ``regular_time`` group of the source's resolved-index record describes its time
    coordinate's dimension with its ``cadence_s``. A dimension counts when every array
    that carries it lies in a group that describes it with one cadence.

    Raises:
        LayoutRefusedError: Arrays carry a dimension sized in hours under two cadences, or
            under a cadence in one group and none in another.
    """
    hours = _hours_dimensions(profile)
    if not hours:
        return {}
    record = product.manager.get_resolved_index(product=product.label)
    groups = record.index.get("groups") if record is not None else None
    described: dict[str, tuple[str, int]] = {}
    for group, entry in groups.items() if isinstance(groups, Mapping) else ():
        if not isinstance(entry, Mapping) or entry.get("kind") != "regular_time":
            continue
        params = entry.get("params")
        params = params if isinstance(params, Mapping) else {}
        cadence = params.get("cadence_s")
        if not isinstance(cadence, int) or isinstance(cadence, bool) or cadence < 1:
            continue
        node = str(group).strip("/")
        dimension = _time_coordinate(source, node, params.get("coordinate"))
        if dimension is not None:
            described[node] = (dimension, cadence)
    seen: dict[str, dict[int | None, list[str]]] = {}
    for path, array in sorted(source.arrays.items()):
        for dimension in set(array.description.dimension_names or ()) & hours:
            entry = described.get(posixpath.dirname(path))
            cadence = entry[1] if entry is not None and entry[0] == dimension else None
            seen.setdefault(dimension, {}).setdefault(cadence, []).append(path)
    steps: dict[str, int] = {}
    refusals: list[LayoutRefusal] = []
    for dimension, by_cadence in sorted(seen.items()):
        cadences = sorted(by_cadence, key=lambda value: -1 if value is None else value)
        if len(cadences) == 1:
            if cadences[0] is not None:
                steps[dimension] = cadences[0]
            continue
        listed = "; ".join(
            f"{'no cadence' if cadence is None else f'{cadence} s'} for {', '.join(by_cadence[cadence])}"
            for cadence in cadences
        )
        refusals.append(
            LayoutRefusal(
                by_cadence[cadences[-1]][0],
                Message(
                    "Hours on {dimension!r} have no one step: the resolved-index record gives "
                    "{listed}. Give a step count instead.",
                    dimension=dimension,
                    listed=listed,
                ),
            )
        )
    if refusals:
        raise LayoutRefusedError(refusals)
    return steps


def _report_plan(report: Callable[[str], None], plan: RechunkPlan) -> None:
    for array in plan.arrays:
        report(
            f"array {array.path or '<root>'}: {array.strategy.value}, {array.unit_count} units "
            f"of {list(array.unit)}, band {list(array.band)}, {array.decodes} decodes "
            f"({array.amplification:.2f} per source chunk), expected RSS "
            f"{array.expected_rss} bytes, scratch {array.scratch_bytes} bytes"
        )
    report(
        f"plan: {plan.workers} workers, memory budget {plan.memory_budget} bytes, expected "
        f"RSS {plan.expected_rss} bytes, scratch {plan.scratch_bytes} bytes, "
        f"{plan.decodes} decodes ({plan.amplification:.2f} per source chunk), bytes read "
        f"{'unknown' if plan.bytes_read is None else plan.bytes_read}, layout {plan.layout.digest}"
    )
    report(
        "expected RSS: plan figure; source-side read buffers of the store library are not included"
    )


# --- the journal --------------------------------------------------------------------


@dataclass(frozen=True)
class _Journal:
    run_id: str
    resumed_from: str | None
    source_uri: str
    source_label: str
    source_format: int
    release: str
    snapshot: str
    guarantee: str
    inventory: str
    target_uri: str
    target_label: str
    layout: Mapping[str, Any]
    layout_digest: str
    plan: Mapping[str, Any]
    workers: int
    memory_budget: int
    scratch_uri: str
    documents: tuple[_Document, ...]

    def payload(self) -> dict[str, Any]:
        return {
            "schema_version": JOURNAL_SCHEMA_VERSION,
            "plan_kind": _PLAN_KIND,
            "run_id": self.run_id,
            "resumed_from": self.resumed_from,
            "source": {
                "uri": self.source_uri,
                "label": self.source_label,
                "zarr_format": self.source_format,
                "release": self.release,
                "snapshot": self.snapshot,
                "guarantee": self.guarantee,
                "inventory": self.inventory,
            },
            "target": {"uri": self.target_uri, "label": self.target_label},
            "layout_digest": self.layout_digest,
            "layout": dict(self.layout),
            "assignment": {"rule": "unit k of an array is written by worker k mod workers"},
            "workers": self.workers,
            "memory_budget": self.memory_budget,
            "plan": dict(self.plan),
            "scratch": self.scratch_uri,
            "documents": [{"path": item.path, "digest": item.digest} for item in self.documents],
        }

    def identity(self) -> tuple[Any, ...]:
        return (
            self.source_uri,
            self.source_label,
            self.release,
            self.snapshot,
            self.layout_digest,
            self.target_label,
        )


def _journal_from_bytes(run_id: str, data: bytes) -> _Journal:
    try:
        content = json.loads(data)
        if (
            content.get("schema_version") != JOURNAL_SCHEMA_VERSION
            or content.get("plan_kind") != _PLAN_KIND
            or content["run_id"] != run_id
        ):
            raise ValueError("schema version, plan kind or run id does not match")
        source, target = content["source"], content["target"]
        return _Journal(
            run_id=run_id,
            resumed_from=content["resumed_from"],
            source_uri=str(source["uri"]),
            source_label=str(source["label"]),
            source_format=int(source["zarr_format"]),
            release=str(source["release"]),
            snapshot=str(source["snapshot"]),
            guarantee=str(source["guarantee"]),
            inventory=str(source["inventory"]),
            target_uri=str(target["uri"]),
            target_label=str(target["label"]),
            layout=content["layout"],
            layout_digest=str(content["layout_digest"]),
            plan=content["plan"],
            workers=int(content["workers"]),
            memory_budget=int(content["memory_budget"]),
            scratch_uri=str(content["scratch"]),
            documents=tuple(
                _Document(path=str(item["path"]), digest=str(item["digest"]))
                for item in content["documents"]
            ),
        )
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RechunkRefusedError(
            Message(
                "The journal of rechunk run {run_id} cannot be read: {error}",
                run_id=run_id,
                error=str(exc),
            )
        ) from exc


def _journal_path(run_id: str) -> str:
    return posixpath.join(CONTROL_DIRNAME, RUNS_DIRNAME, run_id, RUN_JOURNAL_FILENAME)


def _completeness_id(run_id: str) -> str:
    return f"{COMPLETENESS_PREFIX}{run_id.removeprefix(RECHUNK_RUN_PREFIX)}"


def _journal_format(journal: _Journal) -> int:
    """Return the target format the journal planned: 2 when it plans a v2 node document."""
    v2 = any(posixpath.basename(item.path) in (_V2_GROUP, _V2_ARRAY) for item in journal.documents)
    return 2 if v2 else 3


@dataclass(frozen=True)
class _JournaledRun:
    """A run whose journal exists and whose start was never recorded."""

    run_id: str
    started_at: float
    status: str = _JOURNALED
    is_terminal: bool = False


def _history(manager: ChunkManager, label: str) -> list[tuple[Any, _Journal]]:
    """Read every rechunk run of the target that has a journal, oldest first."""
    runs, unreadable = manager.scan_runs(product=label)
    broken = sorted(run_id for run_id, _ in unreadable if run_id.startswith(RECHUNK_RUN_PREFIX))
    if broken:
        raise RechunkRefusedError(
            Message(
                "Rechunk runs of product {product} cannot be read: {runs}",
                product=label,
                runs=", ".join(broken),
            )
        )
    recorded = {run.run_id: run for run in runs}
    history: list[tuple[Any, _Journal]] = []
    for order, run_id in enumerate(manager.list_run_journals(label, prefix=RECHUNK_RUN_PREFIX)):
        data = manager.read_run_journal(label, run_id)
        if data is None:
            continue
        journal = _journal_from_bytes(run_id, data)
        run = recorded.get(run_id) or _JournaledRun(run_id=run_id, started_at=float(order))
        history.append((run, journal))
    return sorted(history, key=lambda item: (_chain_depth(item[1], history), item[0].run_id))


def _chain_depth(journal: _Journal, history: Sequence[tuple[Any, _Journal]]) -> int:
    """Count the runs a journal carries on, so a resumed journal sorts after its origin."""
    by_id = {item.run_id: item for _, item in history}
    depth, current, seen = 0, journal, set()
    while current.resumed_from is not None and current.resumed_from in by_id:
        if current.run_id in seen:
            break
        seen.add(current.run_id)
        current = by_id[current.resumed_from]
        depth += 1
    return depth


def _write_journal(manager: ChunkManager, label: str, journal: _Journal) -> None:
    """Store every planned document as a blob, read each back, then create the journal."""
    for item in journal.documents:
        assert item.data is not None
        blob_id = manager.write_metadata_blob(label, item.data)
        if f"{_DIGEST_PREFIX}{blob_id}" != item.digest:
            raise RechunkRefusedError(
                Message("The blob of {document} does not match its digest.", document=item.path)
            )
        manager.read_metadata_blob(label, blob_id)
    manager.write_run_journal(label, journal.run_id, canonical_json_bytes(journal.payload()))


def _with_data(manager: ChunkManager, label: str, journal: _Journal) -> _Journal:
    documents = tuple(
        replace(
            item,
            data=manager.read_metadata_blob(label, item.digest.removeprefix(_DIGEST_PREFIX)),
        )
        for item in journal.documents
    )
    return replace(journal, documents=documents)


# --- workers and claims -------------------------------------------------------------


class _Guard:
    """Stops every writer once a claim is lost, a writer fails, or the caller stops.

    `check` runs before each write: it reads both exclusive claims by name and refuses
    a run that no longer holds either.
    """

    def __init__(
        self,
        source: tuple[ChunkManager, str, ClaimHandle],
        target: tuple[ChunkManager, str, ClaimHandle],
        run_id: str,
    ) -> None:
        self._claims = (source, target)
        self._run_id = run_id
        self._lock = threading.Lock()
        self.stop = threading.Event()

    def check(self) -> None:
        if self.stop.is_set():
            raise _Stopped()
        with self._lock:
            for manager, label, handle in self._claims:
                if handle.lost:
                    self.stop.set()
                    raise ProductUnderMaintenanceError(
                        Message(
                            "Rechunk run {run_id} lost the exclusive maintenance claim "
                            "{claim_domain} of {product}; its writers stopped.",
                            run_id=self._run_id,
                            claim_domain=handle.info.domain,
                            product=label,
                        ),
                        product=label,
                        owner_id=None,
                        stale=None,
                    )
                try:
                    manager.require_exclusive_maintenance(product=label, owner_id=self._run_id)
                except Exception:
                    self.stop.set()
                    raise


class _Stopped(Exception):
    """A writer stopped because another one failed first."""


def _run_workers(guard: _Guard, busy: Sequence[Iterable[Callable[[], None]]]) -> None:
    """Run each busy worker's tasks in its own thread; stop all at the first failure.

    Each iterable yields the tasks of one worker only, lazily, so no two threads write
    one unit and no task exists before its worker reaches it.
    """

    def work(items: Iterable[Callable[[], None]]) -> None:
        try:
            for task in items:
                guard.check()
                task()
        except BaseException:
            guard.stop.set()
            raise

    if not busy:
        return
    if len(busy) == 1:
        work(busy[0])
        return
    errors: list[BaseException] = []
    with ThreadPoolExecutor(max_workers=len(busy), thread_name_prefix="rechunk") as pool:
        futures = [pool.submit(work, items) for items in busy]
        for future in futures:
            error = future.exception()
            if error is not None:
                errors.append(error)
    first = next((error for error in errors if not isinstance(error, _Stopped)), None)
    if first is not None:
        raise first
    if errors:
        raise errors[0]


# --- the payload --------------------------------------------------------------------


def _keeps_nan_bits(data: np.ndarray[Any, Any], fill: Any) -> bool:
    """Whether a unit holds a NaN whose bits differ from a NaN fill.

    Zarr drops a chunk whose cells all equal the fill with NaN equal to NaN, which would
    replace such a NaN with the fill's bits; such a unit keeps its empty chunks.
    """
    if data.dtype.kind != "f" or data.size == 0:
        return False
    fill_value = np.asarray(fill, dtype=data.dtype)
    if not np.isnan(fill_value):
        return False
    nans = np.isnan(data)
    if not nans.any():
        return False
    bits = np.dtype(f"u{data.dtype.itemsize}")
    values = np.ascontiguousarray(data).view(bits)[np.ascontiguousarray(nans)]
    return bool((values != fill_value.reshape(()).view(bits)).any())


@dataclass(frozen=True)
class _Writer:
    """Writes whole units of one array through `guarded_write`.

    With ``every_chunk`` every unit is stored, all-fill ones included: a null v2 fill
    leaves an absent chunk undefined.
    """

    arr: Any
    path: str
    store_id: str
    every_chunk: bool = False

    def write(self, region: Sequence[tuple[int, int]], data: np.ndarray[Any, Any]) -> None:
        from firecube.core.zarr.guard.guarded_write import guarded_write
        from firecube.core.zarr.guard.unit_ownership import WriteFootprint

        box = tuple((int(start), int(stop)) for start, stop in region)
        selection = tuple(slice(start, stop) for start, stop in box)
        guarded_write(
            self.arr,
            WriteFootprint(self.path, box),
            selection,
            data,
            store=self.store_id,
            write_empty_chunks=self.every_chunk or _keeps_nan_bits(data, self.arr.fill_value),
        )


def _selection(region: Sequence[tuple[int, int]]) -> tuple[slice, ...]:
    return tuple(slice(start, stop) for start, stop in region)


def _bands(shape: Sequence[int], band: Sequence[int]) -> Iterator[tuple[tuple[int, int], ...]]:
    """Yield the region of each band in C order, one at a time."""
    for index in range(unit_count(shape, band)):
        yield unit_region(shape, band, index)


def _copy_direct(
    guard: _Guard, read: Any, writer: _Writer, plan: ArrayPlan, shape: Sequence[int]
) -> None:
    """Each worker reads the source region of each of its own units and writes it."""

    def copy(region: tuple[tuple[int, int], ...]) -> None:
        writer.write(region, np.asarray(read[_selection(region)]))

    def tasks(worker: int) -> Iterator[Callable[[], None]]:
        for index in worker_units(plan.unit_count, plan.workers, worker):
            yield functools.partial(copy, unit_region(shape, plan.unit, index))

    _run_workers(guard, [tasks(worker) for worker in range(min(plan.workers, plan.unit_count))])


def _copy_bands(
    guard: _Guard,
    read: Any,
    writer: _Writer,
    shape: Sequence[int],
    band: Sequence[int],
    unit: Sequence[int],
    workers: int,
) -> None:
    """Read one band of whole units at a time; each worker writes its own units from it."""
    for band_region in _bands(shape, band):
        guard.check()
        _copy_band(guard, read, writer, shape, band_region, unit, workers)


def _copy_band(
    guard: _Guard,
    read: Any,
    writer: _Writer,
    shape: Sequence[int],
    band_region: tuple[tuple[int, int], ...],
    unit: Sequence[int],
    workers: int,
) -> None:
    """Read one band and write its units; the band is released when this returns.

    Nothing outside this frame keeps the band, so the next band is read only after
    this one and every task that sliced it are gone.
    """
    buffer = np.asarray(read[_selection(band_region)])
    origin = [start for start, _ in band_region]
    units = region_units(shape, unit, band_region)

    def tasks(worker: int) -> Iterator[Callable[[], None]]:
        for index in units:
            if worker_of(index, workers) != worker:
                continue
            region = unit_region(shape, unit, index)
            local = tuple(
                slice(start - offset, stop - offset)
                for (start, stop), offset in zip(region, origin, strict=True)
            )
            yield functools.partial(writer.write, region, buffer[local])

    busy = sorted({worker_of(index, workers) for index in units})
    _run_workers(guard, [tasks(worker) for worker in busy])


def _scratch_documents(target_document: Mapping[str, Any], chunks: Sequence[int]) -> bytes:
    document = {
        key: value
        for key, value in target_document.items()
        if key not in ("attributes", "dimension_names")
    }
    document["chunk_grid"] = {"name": "regular", "configuration": {"chunk_shape": list(chunks)}}
    document["chunk_key_encoding"] = {"name": "default", "configuration": {"separator": "/"}}
    document["codecs"] = [_thaw(codec) for codec in SCRATCH_CODECS]
    return _dump(document)


# --- the executor -------------------------------------------------------------------


def rechunk_product(
    product: Product,
    *,
    target: StorageUri | str,
    profile: LayoutProfile,
    memory_budget: int,
    workers: int = 4,
    product_name: str | None = None,
    scratch: StorageUri | str | None = None,
    dry_run: bool = False,
    write_mode: str | None = None,
    execution: ExecutionParams | None = None,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> RechunkResult:
    """Copy a released Zarr product into a new Zarr product in the layout of *profile*.

    The run holds the exclusive maintenance claim of the source and of the target. It
    plans every target array and document, journals the plan in the target, then writes
    the payload, each unit by the one worker that owns it. It then writes every array
    document, every group document and the root, each consolidated image included. It
    compares the whole target with the source bit for bit, with the plan as the expected
    layout, and checks the source against its release. It takes a snapshot of the
    target and writes the completeness record last. A failed check
    writes no record. An interrupted run resumes from its journal. Before the documents,
    the run deletes the write temporaries and staging files of planned keys that an
    interruption left in a local target.

    A profile in Zarr format 2 writes a v2 export: v2 documents only, a root
    ``.zmetadata``, and every chunk of an array whose v2 fill is null. Its
    completeness record holds ``zarr_format`` 2.

    Args:
        product: The source, from `open_product`. It must record its label and have a
            current release that records a digest inventory or object versions.
        target: The URI of the new product; it must not exist, unless it holds an
            unfinished rechunk of the same source and layout, which the run resumes.
        profile: The target layout. Its format, 3 or 2, is the target's.
        memory_budget: Bytes the plan lets an array's copy hold: its target encode buffers
            and one decoded source chunk per worker. It is a plan figure, not a memory
            ceiling; source-side read buffers of the store library are not included.
        workers: Writer threads; target unit ``k`` of an array is written by worker ``k % workers``.
        product_name: The target's label; `None` keeps the source's label.
        scratch: Where a two-stage copy keeps its scratch arrays, outside every product
            and on the source's storage. `None` names the target URI followed by
            `SCRATCH_SUFFIX`. Each scratch array's objects are removed after its copy. The
            obstore driver removes no directory, so a local scratch keeps empty directories.
        dry_run: Plan and report; write nothing, take no claim, create no target.
        write_mode: Refuses any value: the rechunk takes no write mode.
        execution: Refuses any value: the rechunk builds no `ExecutionParams`.
        report: Receives progress and plan lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Returns:
        The outcome, the run, the source release and the plan.

    Raises:
        ConfigurationError: `write_mode` or `execution` is given, the target lies inside
            the source or another product, holds the source, or uses other storage, or the
            scratch lies inside the source, the target or a product, holds the source, or
            is on other storage. A local path is compared by its real path. A resume
            checks the scratch its journal names.
        LayoutRefusedError: The profile cannot be resolved or planned; a configuration error.
        CrosswalkRefusedError: A node of a v2 export cannot cross into v2, such as a
            NaN-payload or hex fill; a configuration error.
        ProductLabelMissingError: The source records no product label.
        RechunkRefusedError: The source has no usable release, changed since it, is an
            unverified rechunk target, or the target exists with another content.
        RechunkVerificationError: The target differs from the source, the source left
            its release, or the target holds a write temporary or staging file that no
            planned unit or document owns.
            No completeness record is written.
        ClaimConflictError: Another owner holds an exclusive maintenance claim.
        ProductUnderMaintenanceError: The run lost a claim; its writers stopped.
    """
    from firecube.core.product.open import open_product

    _refuse_execution(write_mode, execution)
    if not isinstance(workers, int) or isinstance(workers, bool) or workers < 1:
        raise ConfigurationError(
            Message(
                "{workers} must be at least 1, got {value!r}.",
                workers=Param("workers"),
                value=workers,
            )
        )
    manager, label = product.manager, product.label
    source_uri = product.identity.product_uri
    target_uri = target if isinstance(target, StorageUri) else StorageUri.parse(target)
    driver = product.session.driver
    _refuse_places(source_uri, target_uri, driver)
    if manager.recorded_product_label() is None:
        raise ProductLabelMissingError(source_uri.to_str())
    scratch_uri = (
        StorageUri.parse(f"{target_uri.to_str().rstrip('/')}{SCRATCH_SUFFIX}")
        if scratch is None
        else scratch
        if isinstance(scratch, StorageUri)
        else StorageUri.parse(scratch)
    )
    _refuse_scratch(scratch_uri, source_uri, target_uri, driver)
    _require_complete_source(product)
    guarantee = _guarantee(product)
    planned = _plan(
        product,
        manager.enumerate_metadata_documents(label),
        profile,
        memory_budget=memory_budget,
        workers=workers,
    )
    target_label = product_name or label
    report(
        f"source {source_uri.to_str()} at release {guarantee.release} (snapshot "
        f"{guarantee.snapshot}), held by its {guarantee.kind}; {len(planned.layout.arrays)} "
        f"arrays, layout {planned.layout.digest}; {workers} workers"
    )
    with open_product(
        target_uri,
        format="zarr",
        driver=product.session.driver,
        product_name=target_label,
        require_label=False,
    ) as target_product:
        state = _target_state(target_product, product, guarantee, planned, warn)
        if dry_run:
            _report_plan(report, planned.plan)
            report(f"{state.describe()}; nothing is written")
            return _result("dry-run", None, target_product, guarantee, planned, state)
        return _run(
            product,
            target_product,
            guarantee=guarantee,
            planned=planned,
            scratch_uri=scratch_uri,
            report=report,
            warn=warn,
        )


@dataclass(frozen=True)
class _TargetState:
    kind: Literal["fresh", "resume", "complete"]
    pending: tuple[Any, _Journal] | None = None

    def describe(self) -> str:
        if self.kind == "fresh":
            return "would create the target"
        assert self.pending is not None
        if self.kind == "complete":
            return f"the target already holds this copy, from run {self.pending[1].run_id}"
        return f"would resume rechunk run {self.pending[1].run_id}"


def _target_state(
    target: Product,
    source: Product,
    guarantee: _Guarantee,
    planned: _Planned,
    warn: Callable[[str], None],
) -> _TargetState:
    """Decide whether the target is fresh, resumable or complete; refuse anything else.

    Reads only: a fresh target is not created here.

    Raises:
        RechunkRefusedError: The target holds objects and no rechunk journal of this
            source and layout, or several, or its journal names other workers or budget.
        ConfigurationError: The scratch location of a resumable journal is not admitted now.
    """
    target_uri = target.identity.product_uri
    fs = target.session.fs()
    if not fs.exists(target_uri):
        return _TargetState("fresh")
    prefix = target_uri.path.rstrip("/") + "/"
    keys = [uri.path.removeprefix(prefix) for uri in fs.find(target_uri)]
    if not keys:
        return _TargetState("fresh")
    manager = target.manager
    history = _history(manager, target.label)
    if not history:
        # A run stopped before its journal leaves its claims and the label stamp only.
        runs, unreadable = manager.scan_runs(product=target.label)
        if runs or unreadable or any(not _is_control(key) for key in keys):
            raise _refuse_existing(target_uri.to_str(), "it holds objects and no rechunk journal")
        return _TargetState("fresh")
    run, journal = history[-1]
    expected = (
        source.identity.product_uri.to_str(),
        source.label,
        guarantee.release,
        guarantee.snapshot,
        planned.layout.digest,
        target.label,
    )
    if journal.identity() != expected:
        raise _refuse_existing(
            target_uri.to_str(),
            Message(
                "its rechunk run {run_id} copies {uri} at release {version!r} into layout "
                "{layout}, not this source, release and layout",
                run_id=journal.run_id,
                uri=journal.source_uri,
                version=journal.release,
                layout=journal.layout_digest,
            ),
        )
    if (journal.workers, journal.memory_budget) != (
        planned.plan.workers,
        planned.plan.memory_budget,
    ):
        raise _refuse_existing(
            target_uri.to_str(),
            Message(
                "its rechunk run {run_id} was planned with {workers} {count} and "
                "{memory_budget} {budget}; resume it with the same values",
                run_id=journal.run_id,
                workers=Param("workers"),
                count=journal.workers,
                memory_budget=Param("memory_budget"),
                budget=journal.memory_budget,
            ),
        )
    planned_digests = [(item.path, item.digest) for item in planned.documents]
    if [(item.path, item.digest) for item in journal.documents] != planned_digests:
        raise _refuse_existing(
            target_uri.to_str(),
            Message(
                "the documents its rechunk run {run_id} planned differ from the documents "
                "this run plans",
                run_id=journal.run_id,
            ),
        )
    if run.status == "complete":
        return _TargetState("complete", (run, journal))
    # A resume writes its scratch where the journal says, so admit that location again.
    _refuse_scratch(
        StorageUri.parse(journal.scratch_uri),
        source.identity.product_uri,
        target_uri,
        source.session.driver,
    )
    return _TargetState("resume", (run, journal))


def _refuse_existing(target_uri: str, detail: str | Message) -> RechunkRefusedError:
    return RechunkRefusedError(
        Message(
            "The target {target} exists and {detail}; a rechunk writes a new product, or "
            "resumes its own unfinished copy of the same source and layout.",
            target=target_uri,
            detail=detail,
        )
    )


def _result(
    outcome: Literal["rechunked", "already-complete", "dry-run"],
    run_id: str | None,
    target: Product,
    guarantee: _Guarantee,
    planned: _Planned,
    state: _TargetState | None = None,
    *,
    resumed_from: str | None = None,
    after_snapshot: str | None = None,
    record: str | None = None,
) -> RechunkResult:
    if outcome == "dry-run" and state is not None and state.pending is not None:
        resumed_from = state.pending[1].run_id
    return RechunkResult(
        outcome=outcome,
        run_id=run_id,
        target_uri=target.identity.product_uri.to_str(),
        product=target.label,
        source_release=guarantee.release,
        source_snapshot=guarantee.snapshot,
        guarantee=guarantee.kind,
        layout_digest=planned.layout.digest,
        plan=planned.plan,
        resumed_from=resumed_from,
        after_snapshot=after_snapshot,
        completeness_record=record,
    )


def _release_all(handles: Sequence[ClaimHandle], warn: Callable[[str], None]) -> None:
    for handle in reversed(handles):
        try:
            handle.release()
        except Exception as exc:
            warn(
                Message(
                    "Warning: claim {claim_domain} not released: {error}",
                    claim_domain=handle.info.domain,
                    error=_text(exc),
                )
            )


def _run(
    source: Product,
    target: Product,
    *,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> RechunkResult:
    """Admit both claims, journal, copy, publish, verify, record and complete one run."""
    first = _target_state(target, source, guarantee, planned, warn)
    pending = first.pending
    interrupted = pending is not None and first.kind == "resume" and _resumable_in_place(pending[0])
    if first.kind == "complete" or interrupted:
        assert pending is not None
        run_id = pending[1].run_id
    else:
        run_id = f"{RECHUNK_RUN_PREFIX}{uuid.uuid4()}"
    handles: list[ClaimHandle] = []
    try:
        handles.append(
            source.manager.acquire_exclusive_maintenance(product=source.label, run_id=run_id)
        )
        handles.append(
            target.manager.acquire_exclusive_maintenance(product=target.label, run_id=run_id)
        )
        # Another process may have written the target since the first read: decide again.
        again = _target_state(target, source, guarantee, planned, warn)
        before = None if pending is None else pending[1].run_id
        after = None if again.pending is None else again.pending[1].run_id
        if (again.kind, after) != (first.kind, before) and not (
            first.kind == "fresh" and again.kind == "fresh"
        ):
            raise RechunkRefusedError(
                Message(
                    "The target {target} changed while run {run_id} waited for its claims; "
                    "run the rechunk again.",
                    target=target.identity.product_uri.to_str(),
                    run_id=run_id,
                )
            )
        # The source may have changed while the claim was free.
        _require_release_documents(
            source.manager,
            source.label,
            source.manager.read_release(source.label, guarantee.release),
            source.identity.product_uri.to_str(),
        )
        guard = _Guard(
            (source.manager, source.label, handles[0]),
            (target.manager, target.label, handles[1]),
            run_id,
        )
        return _execute(
            source,
            target,
            guard=guard,
            run_id=run_id,
            state=again,
            interrupted=interrupted,
            guarantee=guarantee,
            planned=planned,
            scratch_uri=scratch_uri,
            report=report,
            warn=warn,
        )
    finally:
        _release_all(handles, warn)


def _resumable_in_place(run: Any) -> bool:
    """Whether the run is unfinished, so it resumes under its own id."""
    return not run.is_terminal


def _execute(
    source: Product,
    target: Product,
    *,
    guard: _Guard,
    run_id: str,
    state: _TargetState,
    interrupted: bool,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> RechunkResult:
    manager, label = target.manager, target.label
    pending = state.pending
    started = interrupted and pending is not None and pending[0].status != _JOURNALED
    scope_meta: dict[str, Any] = {
        "run_kind": _RUN_KIND,
        "journal": _journal_path(run_id),
        "source_uri": source.identity.product_uri.to_str(),
        "source_label": source.label,
        "source_release": guarantee.release,
        "source_snapshot": guarantee.snapshot,
        "guarantee": guarantee.kind,
        "layout_digest": planned.layout.digest,
    }

    def record_failure(error: str) -> None:
        nonlocal started
        try:
            if not started:
                manager.record_maintenance_started(
                    product=label, run_id=run_id, op=MAINTENANCE_OP_MIGRATE, scope_meta=scope_meta
                )
                started = True
            manager.record_maintenance_failed(
                product=label,
                run_id=run_id,
                op=MAINTENANCE_OP_MIGRATE,
                scope_meta=scope_meta,
                error=error,
            )
        except Exception as exc:
            warn(Message("Warning: rechunk failure not recorded: {error}", error=_text(exc)))

    if state.kind == "complete":
        assert pending is not None
        found = _verified_record(manager, label, planned.layout.digest)
        if found is not None:
            report(f"target {target.identity.product_uri.to_str()} already holds this copy")
            return _result(
                "already-complete",
                run_id,
                target,
                guarantee,
                planned,
                after_snapshot=found[1].get("after_snapshot"),
                record=_journal_path(found[0]),
            )
        raise RechunkRefusedError(
            Message(
                "The target {target} records rechunk run {run_id} complete, and its documents "
                "no longer match its completeness record.",
                target=target.identity.product_uri.to_str(),
                run_id=run_id,
            )
        )
    try:
        if pending is not None:
            journal = _with_data(manager, label, pending[1])
            if not interrupted:
                journal = replace(journal, run_id=run_id, resumed_from=pending[1].run_id)
                _write_journal(manager, label, journal)
            report(f"resuming the plan of rechunk run {pending[1].run_id}")
        else:
            journal = _Journal(
                run_id=run_id,
                resumed_from=None,
                source_uri=source.identity.product_uri.to_str(),
                source_label=source.label,
                source_format=planned.source.zarr_format,
                release=guarantee.release,
                snapshot=guarantee.snapshot,
                guarantee=guarantee.kind,
                inventory=guarantee.inventory_id,
                target_uri=target.identity.product_uri.to_str(),
                target_label=label,
                layout=planned.layout.to_json(),
                layout_digest=planned.layout.digest,
                plan=planned.plan.to_json(),
                workers=planned.plan.workers,
                memory_budget=planned.plan.memory_budget,
                scratch_uri=scratch_uri.to_str(),
                documents=planned.documents,
            )
            _report_plan(report, planned.plan)
            _write_journal(manager, label, journal)
        scope_meta.update(resumed_from=journal.resumed_from)
        if not started:
            manager.record_maintenance_started(
                product=label, run_id=run_id, op=MAINTENANCE_OP_MIGRATE, scope_meta=scope_meta
            )
            started = True
        after_snapshot, record_path = _apply(
            source,
            target,
            guard=guard,
            journal=journal,
            guarantee=guarantee,
            planned=planned,
            scratch_uri=StorageUri.parse(journal.scratch_uri),
            report=report,
        )
        scope_meta.update(after_snapshot=after_snapshot, completeness_record=record_path)
        manager.record_maintenance_completed(
            product=label, run_id=run_id, op=MAINTENANCE_OP_MIGRATE, scope_meta=scope_meta
        )
    except BaseException as exc:
        record_failure(str(exc) or type(exc).__name__)
        raise
    report(f"rechunked {source.label} into {target.identity.product_uri.to_str()} in run {run_id}")
    return _result(
        "rechunked",
        run_id,
        target,
        guarantee,
        planned,
        resumed_from=journal.resumed_from,
        after_snapshot=after_snapshot,
        record=record_path,
    )


def _live_documents(manager: ChunkManager, label: str) -> dict[str, str]:
    return {
        document.path: document.digest
        for document in _zarr_documents(manager.enumerate_metadata_documents(label))
    }


def _planned_live(target: Product, journal: _Journal) -> dict[str, str]:
    """Return the digest of each planned document the target holds, read by name."""
    fs = target.session.fs()
    root = target.identity.product_uri
    found: dict[str, str] = {}
    for item in journal.documents:
        try:
            raw = fs.read_bytes(root.join(item.path))
        except FileNotFoundError:
            continue
        found[item.path] = metadata_document_digest(raw)
    return found


def _find_record(
    manager: ChunkManager, label: str, layout_digest: str
) -> tuple[str, dict[str, Any]] | None:
    """Return the completeness record of this layout that a run of the target wrote, or `None`.

    A failed run may have written it before its completion was recorded, so the
    record of any run in the target counts, the latest first.
    """
    for record_id in reversed(manager.list_run_journals(label, prefix=COMPLETENESS_PREFIX)):
        record = _read_completeness(manager, label, record_id)
        if record is not None and record.get("layout_digest") == layout_digest:
            return record_id, record
    return None


def _verified_record(
    manager: ChunkManager, label: str, layout_digest: str
) -> tuple[str, dict[str, Any]] | None:
    found = _find_record(manager, label, layout_digest)
    if found is None or found[1]["documents"] != _live_documents(manager, label):
        return None
    return found


def _apply(
    source: Product,
    target: Product,
    *,
    guard: _Guard,
    journal: _Journal,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
) -> tuple[str, str]:
    """Run the phases the target still needs; return the after snapshot and the record path."""
    from firecube.ingestor.runtime.migrate import open_metadata_target

    manager, label = target.manager, target.label
    record_id = _completeness_id(journal.run_id)
    found = _find_record(manager, label, journal.layout_digest)
    if found is not None:
        existing_id, existing = found
        if existing["documents"] != _live_documents(manager, label):
            raise RechunkVerificationError(
                Message(
                    "The documents of {target} changed after run {run_id} verified them.",
                    target=target.identity.product_uri.to_str(),
                    run_id=str(existing.get("run_id")),
                ),
                details=(),
            )
        report("the completeness record exists; recording the run complete")
        return str(existing["after_snapshot"]), _journal_path(existing_id)

    planned_paths = {item.path: item.digest for item in journal.documents}
    # A walk from the root misses the documents below a group whose document is absent,
    # so every planned document is read by name as well.
    live = {**_live_documents(manager, label), **_planned_live(target, journal)}
    third = sorted(
        path for path, digest in live.items() if planned_paths.get(path) not in (None, digest)
    ) + sorted(path for path in live if path not in planned_paths)
    if third:
        raise RechunkRefusedError(
            Message(
                "Rechunk run {run_id} stopped part way, and {listed} now hold bytes it did not "
                "plan; remove the target and run the rechunk again.",
                run_id=journal.run_id,
                listed=", ".join(third),
            ),
            paths=tuple(third),
        )
    metadata = open_metadata_target(session=target.session, manager=manager)
    if not live:
        _copy_payload(
            source, target, metadata.store, guard, journal, guarantee, planned, scratch_uri, report
        )
    else:
        report(f"{len(live)} of {len(journal.documents)} documents exist; the payload is complete")
    _remove_payload_temporaries(target, planned.layout, planned_paths, guard, report)
    written = _publish(metadata, journal, live, guard)
    report(f"wrote {written} of {len(journal.documents)} documents, the root last")

    details = _verify(source, target, planned, report)
    guard.check()
    details += _check_guarantee(source, guarantee)
    if details:
        listed = "; ".join(details[:5])
        more = "" if len(details) <= 5 else f" ({len(details) - 5} more)"
        raise RechunkVerificationError(
            Message(
                "Rechunk run {run_id} found the target unequal to its source or the source "
                "unequal to its release, and wrote no completeness record. {listed}{more}",
                run_id=journal.run_id,
                listed=listed,
                more=more,
            ),
            details=tuple(details),
        )
    report(f"verified: the source matches release {guarantee.release!r}")
    verified = _live_documents(manager, label)
    if verified != planned_paths:
        raise RechunkVerificationError(
            Message(
                "The documents of {target} changed during the verification of run {run_id}.",
                target=target.identity.product_uri.to_str(),
                run_id=journal.run_id,
            ),
            details=(),
        )
    guard.check()
    after = manager.take_snapshot(
        label, run_id=journal.run_id, trigger=_AFTER_TRIGGER, consistency="coherent"
    )
    report(f"after snapshot {after.snapshot_id}")
    record = {
        "schema_version": JOURNAL_SCHEMA_VERSION,
        "kind": _COMPLETE_KIND,
        "record_id": record_id,
        "run_id": journal.run_id,
        "layout_digest": journal.layout_digest,
        "source": {
            "uri": journal.source_uri,
            "label": journal.source_label,
            "release": journal.release,
            "snapshot": journal.snapshot,
            "guarantee": journal.guarantee,
        },
        "after_snapshot": after.snapshot_id,
        "documents": verified,
    }
    if planned.zarr_format != 3:
        # Marks a v2 export; a record without the field is a v3 copy's.
        record["zarr_format"] = planned.zarr_format
    guard.check()
    manager.write_run_journal(label, record_id, canonical_json_bytes(record))
    report(f"completeness record {_journal_path(record_id)}")
    return after.snapshot_id, _journal_path(record_id)


def _copy_payload(
    source: Product,
    target: Product,
    target_store: Any,
    guard: _Guard,
    journal: _Journal,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
) -> None:
    """Write every unit of every array, one array after another."""
    from firecube.core.zarr.guard._unit_locks import _store_identity

    target_uri = target.identity.product_uri
    target_id = _store_identity(target_uri.to_str(), target_store)
    read_store = _zarr_store(source.session, source.identity.product_uri, mode="r")
    if guarantee.kind == _GUARANTEE_VERSIONS:
        versions = {
            key: (str(version), size)
            for key, (size, _digest, version) in _product_objects(guarantee.inventory).items()
            if version is not None
        }
        read_store = _pinned_store(
            read_store, source.session.fs(), source.identity.product_uri, versions
        )
    documents = {item.path: item for item in journal.documents}
    plans = {plan.path: plan for plan in planned.plan.arrays}
    for index, layout in enumerate(planned.layout.arrays):
        array = planned.source.arrays[layout.path]
        plan = plans[layout.path]
        read = _bound_handle(array.documents, planned.source.zarr_format, read_store, layout.path)
        writer, target_document = _target_writer(
            planned.zarr_format, documents, array, layout, target_store, target_id
        )
        shape = layout.shape
        if plan.strategy == Strategy.DIRECT_PULL:
            _copy_direct(guard, read, writer, plan, shape)
        elif plan.strategy == Strategy.BAND_PULL:
            _copy_bands(guard, read, writer, shape, plan.band, plan.unit, plan.workers)
        else:
            _copy_two_stage(
                guard,
                source,
                read,
                writer,
                target_document,
                plan,
                layout,
                scratch_uri,
                journal.run_id,
                index,
            )
        report(
            f"copied array {layout.path or '<root>'}: {plan.unit_count} units, "
            f"{plan.strategy.value}"
        )
    session = source.session
    if session.exists(scratch_uri) and not list(session.find(scratch_uri)):
        # Only an empty scratch root is removed: another run may keep its scratch there.
        # The obstore driver sees no empty directory, so it skips this and leaves them.
        session.delete(scratch_uri)


def _target_writer(
    zarr_format: int,
    documents: Mapping[str, _Document],
    array: _SourceArray,
    layout: ResolvedArrayLayout,
    store: Any,
    store_id: str,
) -> tuple[_Writer, bytes]:
    """Return the writer of one target array and the v3 document its scratch copy derives from.

    A v2 export writes through its planned ``.zarray`` and ``.zattrs``, so v2 readers
    decode exactly what it stores.
    """
    path = layout.path
    if zarr_format == 3:
        data = documents[posixpath.join(path, _V3_NODE)].data
        assert data is not None
        return _Writer(_bound_handle({_V3_NODE: data}, 3, store, path), path, store_id), data
    from firecube.ingestor.runtime.rechunk_v2 import V2_ARRAY, V2_ATTRS, stores_every_chunk

    names: dict[str, bytes] = {}
    for name in (V2_ARRAY, V2_ATTRS):
        data = documents[posixpath.join(path, name)].data
        assert data is not None
        names[name] = data
    handle = _bound_handle(names, 2, store, path)
    writer = _Writer(handle, path, store_id, every_chunk=stores_every_chunk(names[V2_ARRAY]))
    return writer, _dump(_target_array_document(array, layout))


def _copy_two_stage(
    guard: _Guard,
    source: Product,
    read: Any,
    writer: _Writer,
    target_document: bytes,
    plan: ArrayPlan,
    layout: ResolvedArrayLayout,
    scratch_uri: StorageUri,
    run_id: str,
    index: int,
) -> None:
    """Copy the source into an uncompressed scratch array, then the scratch into the target.

    The scratch array lives at ``<scratch>/<run id>/array-<index>``, and the objects of the
    run's scratch directory are removed before and after each array.
    """
    from firecube.core.zarr.guard._unit_locks import _store_identity

    assert plan.read_band is not None and plan.scratch_chunks is not None
    session = source.session
    location = scratch_uri.join(run_id)
    _remove(session, location)
    store = _zarr_store(session, location, mode="w")
    path = f"array-{index}"
    scratch_doc = _scratch_documents(json.loads(target_document), plan.scratch_chunks)
    scratch = _Writer(
        _bound_handle({_V3_NODE: scratch_doc}, 3, store, path),
        path,
        _store_identity(location.to_str(), store),
    )
    try:
        _copy_bands(
            guard, read, scratch, layout.shape, plan.read_band, plan.scratch_chunks, plan.workers
        )
        _copy_bands(guard, scratch.arr, writer, layout.shape, plan.band, plan.unit, plan.workers)
    finally:
        _remove(session, location)


def _remove(session: StorageSession, uri: StorageUri) -> None:
    if session.exists(uri):
        session.delete(uri)


_LOCAL_TEMPORARY: Final = re.compile(r"(?P<stem>.+)\.[0-9a-f]{32}\.partial")
"""The name zarr's LocalStore writes a key under before its rename: key stem, uuid4 hex, ``.partial``."""


def _unit_key(layout: ResolvedArrayLayout, coords: Sequence[int]) -> str:
    """Return the key, below the array, of the unit at *coords* in the array's chunk key encoding."""
    separator = layout.chunk_key_encoding.separator
    # The v3 chunk key encodings: "default" prefixes "c"; "v2" names a scalar "0".
    if layout.chunk_key_encoding.name == "default":
        return separator.join(["c", *map(str, coords)])
    return separator.join(map(str, coords)) or "0"


def _unit_coords(layout: ResolvedArrayLayout, stem: str) -> list[list[int]]:
    """Return the in-grid unit coordinates the digits of *stem* can name, the last one optional."""
    tokens = re.split(r"[./]", stem)
    if layout.chunk_key_encoding.name == "default":
        if tokens[0] != "c":
            return []
        tokens = tokens[1:]
    grid = unit_grid(layout.shape, layout.unit)
    if not grid:
        return [[]]
    if not all(token.isdigit() for token in tokens):
        return []
    coords = [int(token) for token in tokens]
    candidates = [coords] if len(coords) == len(grid) else []
    if len(coords) == len(grid) - 1:
        candidates.append([*coords, 0])
    return [
        candidate
        for candidate in candidates
        if all(0 <= coord < extent for coord, extent in zip(candidate, grid, strict=True))
    ]


def _is_unit_temporary(layout: ResolvedArrayLayout, relative: str) -> bool:
    """Whether *relative*, a path below the array, is the LocalStore temporary of one of its units.

    The temporary of key ``k`` is ``Path(k).with_suffix(".<hex>.partial")``, so its stem
    must round-trip through the array's own chunk key encoding.
    """
    from pathlib import PurePosixPath

    match = _LOCAL_TEMPORARY.fullmatch(posixpath.basename(relative))
    if match is None:
        return False
    stem = posixpath.join(posixpath.dirname(relative), match["stem"])
    # A "." separator puts the last coordinate in the suffix that the temporary replaces.
    return any(
        str(PurePosixPath(_unit_key(layout, candidate)).with_suffix("")) == stem
        for candidate in _unit_coords(layout, stem)
    )


def _is_unit(layout: ResolvedArrayLayout, relative: str) -> bool:
    """Whether *relative*, a path below the array, is the key of one of its units."""
    return any(
        _unit_key(layout, candidate) == relative for candidate in _unit_coords(layout, relative)
    )


def _remove_payload_temporaries(
    target: Product,
    layout: ResolvedLayout,
    documents: Iterable[str],
    guard: _Guard,
    report: Callable[[str], None],
) -> None:
    """Delete the write temporaries an interruption left in a local target for planned keys.

    The run removes each LocalStore temporary and each driver staging file of a planned
    unit or document by its literal name, under the held claims. A second listing then
    refuses any such file left outside the control plane.

    Raises:
        RechunkVerificationError: A file named like a write temporary remains.
    """
    from pathlib import PurePosixPath

    from firecube.core.filesystem.protocol import StagedUpload, StagedUploads

    root = target.identity.product_uri
    if root.protocol != "file":
        return
    session = target.session
    prefix = root.path.rstrip("/") + "/"
    arrays = sorted(layout.arrays, key=lambda array: -len(array.path))
    planned_documents = frozenset(documents)
    # LocalStore names the temporary of document ``d`` after ``Path(d).with_suffix("")``.
    document_stems = frozenset(
        str(PurePosixPath(path).with_suffix("")) for path in planned_documents
    )
    fs = session.fs()
    staging = cast(StagedUploads, fs) if StagedUploads in fs.capabilities() else None

    def temporaries() -> list[tuple[StorageUri, str]]:
        found = []
        for uri in session.find(root):
            relative = uri.path.removeprefix(prefix)
            if not _is_control(relative) and _LOCAL_TEMPORARY.fullmatch(
                posixpath.basename(relative)
            ):
                found.append((uri, relative))
        return found

    def staged() -> list[tuple[StagedUpload, str]]:
        if staging is None:
            return []
        return [
            (upload, upload.uri.path.removeprefix(prefix))
            for upload in staging.staged_uploads(root)
            if not _is_control(upload.uri.path.removeprefix(prefix))
        ]

    def owned(relative: str, test: Callable[[ResolvedArrayLayout, str], bool]) -> bool:
        for array in arrays:
            below = f"{array.path}/" if array.path else ""
            if relative.startswith(below):
                return test(array, relative.removeprefix(below))
        return False

    def owned_temporary(relative: str) -> bool:
        match = _LOCAL_TEMPORARY.fullmatch(posixpath.basename(relative))
        assert match is not None
        stem = posixpath.join(posixpath.dirname(relative), match["stem"])
        return stem in document_stems or owned(relative, _is_unit_temporary)

    def owned_staged(upload: StagedUpload) -> bool:
        key = upload.key.path.removeprefix(prefix)
        return key in planned_documents or owned(key, _is_unit)

    removed = 0
    for uri, relative in temporaries():
        if owned_temporary(relative):
            guard.check()
            session.delete_literal(uri)
            removed += 1
    for upload, _ in staged():
        if staging is not None and owned_staged(upload):
            guard.check()
            staging.remove_staged_upload(upload)
            removed += 1
    if removed:
        report(f"removed {removed} write temporaries an interrupted write left")
    left = sorted([relative for _, relative in temporaries()] + [r for _, r in staged()])
    if left:
        raise RechunkVerificationError(
            Message(
                "The target {target} holds files named like Zarr write temporaries that no "
                "planned unit or document owns, first {path}; remove the target and run the "
                "rechunk again.",
                target=root.to_str(),
                path=left[0],
            ),
            details=tuple(left),
        )


def _publish(metadata: Any, journal: _Journal, live: Mapping[str, str], guard: _Guard) -> int:
    """Create each planned document that is absent, in the journal's order, the root last."""
    from firecube.core.zarr.guard import metadata_authority

    written = 0
    held = metadata_authority.HeldClaim(
        domain_id=exclusive_maintenance_domain(metadata.product).identifier,
        owner_id=journal.run_id,
    )
    with metadata_authority.adopt_held_claim(metadata.scope, held) as authority:
        for item in journal.documents:
            if live.get(item.path) == item.digest:
                continue
            assert item.data is not None
            guard.check()
            try:
                metadata_authority.publish_raw(
                    authority, metadata.store, item.path, item.data, expect=ABSENT
                )
            except metadata_authority.DocumentPreconditionError as exc:
                raise RechunkRefusedError(
                    Message(
                        "A planned document changed during rechunk run {run_id}: {document} "
                        "holds bytes the run did not plan.",
                        run_id=journal.run_id,
                        document=item.path,
                    ),
                    paths=(item.path,),
                ) from exc
            written += 1
    return written


def _verify(
    source: Product, target: Product, planned: _Planned, report: Callable[[str], None]
) -> list[str]:
    """Compare the stored target with the source; return one sentence per failing difference.

    The source is the first store and the target the second, which must equal the plan.
    Both read through the source's driver settings.
    """
    from firecube.core.zarr.strict_compare import strict_compare_zarr_stores

    driver = source.session.driver
    source_uri = source.identity.product_uri
    found = strict_compare_zarr_stores(
        source_uri.to_str(),
        target.identity.product_uri.to_str(),
        storage_type="s3" if source_uri.is_remote() else "local",
        storage_driver=driver.driver,
        anonymous=driver.anonymous,
        driver=driver,
        a_format=planned.source.zarr_format,
        b_format=planned.zarr_format,
        expected_layout=_expected_layout(planned.layout, planned.zarr_format, planned.documents),
    )
    details = [difference.detail for difference in found.differences]
    if not details:
        report(f"verified: the target equals the source bit for bit on {len(found.arrays)} arrays")
    return details


def _text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)
