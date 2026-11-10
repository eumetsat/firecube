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

"""Read the rechunk source's Zarr documents, and its payload pinned to a release."""

from __future__ import annotations

import asyncio
import itertools
import math
import posixpath
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, cast

import numpy as np

from firecube.core.controlplane.types import CONTROL_DIRNAME
from firecube.core.errors import Message
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.codec_pipeline import read_codec_chain
from firecube.core.zarr.crosswalk import CrosswalkRefusedError, to_v3
from firecube.core.zarr.layout import ArrayDescription, unit_grid
from firecube.core.zarr.metadata_documents import (
    MetadataDocument,
    MetadataDocumentKind,
    NodeView,
    parse_node_document,
)
from firecube.maintenance.zarr.rechunk.errors import RechunkRefusedError

_V3_NODE: Final = "zarr.json"
_V2_GROUP: Final = ".zgroup"
_V2_ARRAY: Final = ".zarray"
_V2_ATTRS: Final = ".zattrs"
_V2_IMAGE: Final = ".zmetadata"
_CONSOLIDATED_KEY: Final = "consolidated_metadata"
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
    facts = read_codec_chain(document.get("codecs"), grid)
    if facts.sharded:
        inner = _sizes(facts.chunks, "inner chunk shape", path)
        return {"chunks": inner, "shards": outer, "codecs": facts.codecs}
    return {"chunks": outer, "shards": None, "codecs": facts.codecs or None}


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
