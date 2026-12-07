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

"""The Zarr v2 documents of a rechunk export, planned from the target's v3 view.

`plan_v2_documents` projects each planned v3 node through the crosswalk into its
``.zarray`` or ``.zgroup`` and ``.zattrs``, and builds each ``.zmetadata`` image from
them. The export writes no ``zarr.json``. An integer array gets a null v2 fill, as
decided in L1 (2026-11-08), so the copy stores every one of its chunks. The module
reads and writes no store.
"""

from __future__ import annotations

import json
import posixpath
from collections.abc import Collection, Mapping
from typing import TYPE_CHECKING, Any, Final

from firecube.core.zarr.crosswalk import CrosswalkRefusal, CrosswalkRefusedError, to_v2, to_v3
from firecube.core.zarr.metadata_documents import (
    MetadataDocument,
    MetadataDocumentKind,
    build_consolidated_image,
    metadata_document_digest,
    parse_node_document,
)

if TYPE_CHECKING:
    from firecube.core.zarr.strict_compare import StoredLayout

__all__ = ["V2_ARRAY", "V2_ATTRS", "plan_v2_documents", "stores_every_chunk", "v2_stored_layouts"]

V2_ARRAY: Final = ".zarray"
"""The v2 array document name."""

V2_ATTRS: Final = ".zattrs"
"""The v2 attributes document name."""

_V2_GROUP: Final = ".zgroup"
_V2_IMAGE: Final = ".zmetadata"


def _depth_order(node: str) -> tuple[int, int, str]:
    """Sort key: deeper nodes first, the root last."""
    return (0 if node else 1, -node.count("/"), node)


def _v3_view(node: str, content: Mapping[str, Any], kind: MetadataDocumentKind) -> Any:
    raw = json.dumps(content, ensure_ascii=False, allow_nan=True).encode("utf-8")
    path = posixpath.join(node, "zarr.json")
    return parse_node_document(MetadataDocument(path, kind, raw, metadata_document_digest(raw)))


def plan_v2_documents(
    arrays: Mapping[str, Mapping[str, Any]],
    groups: Mapping[str, Mapping[str, Any]],
    images: Collection[str],
) -> tuple[tuple[str, bytes], ...]:
    """Plan every document of a v2 export, in write order.

    Arrays come deepest first, then groups, the root last; each node writes its
    ``.zattrs`` before its ``.zarray`` or ``.zgroup``. The ``.zmetadata`` images follow,
    the root's last.

    Args:
        arrays: Each array's target ``zarr.json`` content, by array path. Its layout
            keys hold the target layout.
        groups: Each group's ``zarr.json`` content, by group path.
        images: The groups that get a ``.zmetadata`` built from the documents below them.

    Returns:
        Each store-relative document path with its bytes.

    Raises:
        CrosswalkRefusedError: A node cannot cross into v2; the error lists the refusals
            of every node.
    """
    refusals: list[CrosswalkRefusal] = []
    created: dict[str, bytes] = {}
    order: list[str] = []
    nodes = [
        *((path, arrays[path], MetadataDocumentKind.V3_ARRAY) for path in sorted(arrays)),
        *((node, groups[node], MetadataDocumentKind.V3_GROUP) for node in sorted(groups)),
    ]
    for node, content, kind in nodes:
        try:
            result = to_v2(_v3_view(node, content, kind))
        except CrosswalkRefusedError as exc:
            refusals.extend(exc.refusals)
            continue
        created.update(result.encoded())
    if refusals:
        raise CrosswalkRefusedError(refusals)
    for node in [*sorted(arrays, key=_depth_order), *sorted(groups, key=_depth_order)]:
        primary = V2_ARRAY if node in arrays else _V2_GROUP
        order += [posixpath.join(node, V2_ATTRS), posixpath.join(node, primary)]
    for node in sorted(images, key=_depth_order):
        prefix = f"{node}/" if node else ""
        subtree = {
            path.removeprefix(prefix): data
            for path, data in created.items()
            if path.startswith(prefix)
        }
        image = posixpath.join(node, _V2_IMAGE)
        created[image] = build_consolidated_image(subtree, 2)
        order.append(image)
    return tuple((path, created[path]) for path in order)


def _array_view(path: str, documents: Mapping[str, bytes]) -> Any:
    def document(name: str, kind: MetadataDocumentKind) -> MetadataDocument:
        raw = documents[posixpath.join(path, name)]
        return MetadataDocument(
            posixpath.join(path, name), kind, raw, metadata_document_digest(raw)
        )

    attrs = document(V2_ATTRS, MetadataDocumentKind.V2_ATTRS)
    return parse_node_document(document(V2_ARRAY, MetadataDocumentKind.V2_ARRAY), attrs=attrs)


def v2_stored_layouts(
    paths: Collection[str], documents: Mapping[str, bytes]
) -> dict[str, StoredLayout]:
    """Return the layout each planned v2 array must have, in the strict comparison's terms.

    A v2 array's codecs and key encoding are its crosswalk projection into v3, as the
    strict comparison reads them.

    Args:
        paths: The array paths.
        documents: The planned documents by store-relative path.

    Returns:
        One layout per array path.
    """
    from firecube.core.zarr.strict_compare import StoredLayout

    layouts: dict[str, StoredLayout] = {}
    for path in paths:
        (projected,) = to_v3(_array_view(path, documents)).documents.values()
        grid = projected["chunk_grid"]["configuration"]["chunk_shape"]
        layouts[path] = StoredLayout(
            zarr_format=2,
            chunks=tuple(grid),
            shards=None,
            codecs=tuple(projected["codecs"]),
            chunk_key_encoding=projected["chunk_key_encoding"],
        )
    return layouts


def stores_every_chunk(zarray: bytes) -> bool:
    """Whether a planned ``.zarray`` has a null fill, so every chunk of it must be stored."""
    content = json.loads(zarray)
    return isinstance(content, dict) and content.get("fill_value", 0) is None
