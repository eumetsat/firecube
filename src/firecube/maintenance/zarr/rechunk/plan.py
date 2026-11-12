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

"""Plan the target documents of a rechunk and the copy that writes them."""

from __future__ import annotations

import json
import posixpath
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from firecube.core.errors import Message
from firecube.core.zarr.layout import (
    LayoutProfile,
    RechunkPlan,
    ResolvedArrayLayout,
    ResolvedLayout,
    plan_rechunk,
    resolve_layout,
)
from firecube.core.zarr.metadata_documents import (
    MetadataDocument,
    build_consolidated_image,
    metadata_document_digest,
)
from firecube.maintenance.zarr.rechunk.errors import RechunkRefusedError
from firecube.maintenance.zarr.rechunk.source import (
    _CONSOLIDATED_KEY,
    _V3_NODE,
    _depth_order,
    _read_source,
    _require_every_chunk,
)
from firecube.maintenance.zarr.rechunk.time_steps import _time_steps

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.core.zarr.strict_compare import StoredLayout
    from firecube.maintenance.zarr.rechunk.source import _Source, _SourceArray

_SHARDING: Final = "sharding_indexed"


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
            },
            *(_thaw(codec) for codec in layout.codecs_after_sharding),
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
        from firecube.maintenance.zarr.rechunk.v2 import v2_stored_layouts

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
            if array.codecs_after_sharding:
                shard_index["codecs_after_sharding"] = _thaw(array.codecs_after_sharding)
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
        from firecube.maintenance.zarr.rechunk.v2 import plan_v2_documents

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
