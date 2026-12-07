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

"""Bit-exact comparison of two Zarr stores, each read in one explicit format.

Values compare as uint8 views of little-endian decoded slabs, so a NaN payload,
a signed zero and a byte-order change each count. Dtype, fill bytes, attributes
and dimension names must be equal. Chunks, shards, codecs and key encoding are
layout: they are reported, and they fail only against an expected layout.
Between a v2 and a v3 store, each projected field must hold its crosswalk row.
The module writes nothing.
"""

from __future__ import annotations

import base64
import binascii
import dataclasses
import itertools
import json
import math
import posixpath
import struct
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, cast

import numpy as np

from firecube.core.config import StorageConfig
from firecube.core.errors import ConfigurationError, Message
from firecube.core.filesystem.ops import create_filesystem_for_uri
from firecube.core.filesystem.store_factory import create_zarr_store
from firecube.core.zarr.codec_pipeline import read_codec_chain
from firecube.core.zarr.crosswalk import CrosswalkRefusedError, check_rows, to_v3
from firecube.core.zarr.metadata_documents import (
    ABSENT,
    MetadataDocument,
    MetadataDocumentKind,
    NodeView,
    build_consolidated_image,
    enumerate_metadata_documents,
    parse_node_document,
)

if TYPE_CHECKING:
    from firecube.core.filesystem.protocol import StorageFilesystem
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.uri import StorageUri

__all__ = [
    "LayoutDifference",
    "StoredLayout",
    "StrictCompareReport",
    "StrictDifference",
    "StrictDifferenceKind",
    "strict_compare_zarr_stores",
]


STRICT_COMPARE_SLAB_BYTES: Final[int] = 128 * 1024 * 1024
"""Default bound on the decoded bytes of one comparison slab, per store."""

_CLASSIFY_BLOCK_BYTES: Final[int] = 8 * 1024 * 1024
"""Bound on the bytes per store that one step of the difference classification reads."""


class StrictDifferenceKind(StrEnum):
    """The class of one difference a strict comparison finds."""

    MISSING_ARRAY = "missing_array"
    """An array exists in one store only."""
    MISSING_GROUP = "missing_group"
    """A group exists in one store only."""
    NODE_TYPE = "node_type"
    """A path is an array in one store and a group in the other."""
    SHAPE = "shape"
    """The array shapes differ."""
    DTYPE = "dtype"
    """The decoded data types differ."""
    FILL = "fill"
    """The fill values differ in their bytes, or a fill crosswalk row does not hold."""
    ATTRIBUTES = "attributes"
    """An attribute differs, is missing, or is extra."""
    DIMENSION_NAMES = "dimension_names"
    """The dimension names differ."""
    PROJECTION = "projection"
    """A v2 and a v3 node differ in a field that no crosswalk row declares, or cannot cross."""
    UNSUPPORTED = "unsupported"
    """A document, data type or fill value is outside what the comparison reads."""
    NAN_PAYLOAD = "nan_payload"
    """Elements are NaN in both stores with different bits."""
    SIGNED_ZERO = "signed_zero"
    """Elements are zero in both stores with different signs."""
    BYTE_ORDER = "byte_order"
    """Elements hold the same bytes in reversed order: a wrong-endian view."""
    VALUE = "value"
    """Elements hold different values."""
    MISSING_CHUNK = "missing_chunk"
    """A v2 array with a null fill lacks a stored chunk, so its value is undefined."""
    CONSOLIDATED_IMAGE = "consolidated_image"
    """A consolidated image differs from the rebuild of its own documents."""
    LAYOUT = "layout"
    """The second store's layout differs from the expected layout."""


@dataclass(frozen=True)
class StrictDifference:
    """One difference that makes a strict comparison fail.

    Attributes:
        kind: The class of the difference.
        path: The node path, ``""`` for the root.
        detail: One sentence that names the difference.
        field: The attribute name, crosswalk field or layout field, when one applies.
        a: The first store's value, ``ABSENT`` when it lacks one; for a value kind, the
            first differing element as little-endian hex.
        b: The second store's value, in the same form; for a layout kind, the found value.
        count: The number of differing elements or missing chunks, for those kinds.
        index: The first differing element's index, for a value kind.
        row: The crosswalk row id that judged the field, when one did.
    """

    kind: StrictDifferenceKind
    path: str
    detail: str
    field: str | None = None
    a: Any = None
    b: Any = None
    count: int | None = None
    index: tuple[int, ...] | None = None
    row: str | None = None


@dataclass(frozen=True)
class StoredLayout:
    """How one array is stored, in v3 terms for either format.

    A v2 array's codecs and key encoding are its crosswalk projection into v3. A v2
    chain the crosswalk refuses keeps its stored filters and compressor. Every JSON
    value is compared exactly as stored.

    Attributes:
        zarr_format: The format the array's documents use, ``2`` or ``3``.
        chunks: The chunk shape a reader decodes: the inner chunk of a sharded array.
        shards: The shard shape, or ``None`` for an unsharded array.
        codecs: The v3 codec chain of one chunk, without ``sharding_indexed``.
        chunk_key_encoding: The v3 ``chunk_key_encoding`` object.
        shard_index: The ``sharding_indexed`` configuration without ``chunk_shape`` and
            ``codecs``, plus ``codecs_after_sharding`` when codecs follow it; ``None``
            for an unsharded array.
    """

    zarr_format: int
    chunks: tuple[int, ...]
    shards: tuple[int, ...] | None
    codecs: tuple[Any, ...]
    chunk_key_encoding: Any
    shard_index: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class LayoutDifference:
    """One layout field that differs between the two stores.

    Attributes:
        path: The node path, ``""`` for the root.
        field: A `StoredLayout` field name, or ``consolidated`` for a group image.
        a: The first store's value.
        b: The second store's value.
    """

    path: str
    field: str
    a: Any
    b: Any


@dataclass(frozen=True)
class StrictCompareReport:
    """The result of a strict comparison of two Zarr stores.

    Attributes:
        a_format: The format the first store was read in.
        b_format: The format the second store was read in.
        arrays: The array paths both stores hold, sorted.
        differences: Every difference that fails the comparison, in path order.
        layout_differences: Layout differences between the stores; these never fail it.
    """

    a_format: int
    b_format: int
    arrays: tuple[str, ...]
    differences: tuple[StrictDifference, ...]
    layout_differences: tuple[LayoutDifference, ...]

    @property
    def equal(self) -> bool:
        """Whether the comparison found no difference that fails it."""
        return not self.differences


_V3_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V3_GROUP,
        MetadataDocumentKind.V3_ARRAY,
        MetadataDocumentKind.V3_UNPARSED,
    }
)
_V2_NODE_KINDS: Final = frozenset({MetadataDocumentKind.V2_GROUP, MetadataDocumentKind.V2_ARRAY})
_ZARR_KINDS: Final = (
    _V3_KINDS
    | _V2_NODE_KINDS
    | {
        MetadataDocumentKind.V2_ATTRS,
        MetadataDocumentKind.V2_CONSOLIDATED,
    }
)
_V2_DIMENSIONS_ATTR: Final = "_ARRAY_DIMENSIONS"
_CONSOLIDATED_KEY: Final = "consolidated_metadata"
_V3_LAYOUT_KEYS: Final = ("chunk_grid", "chunk_key_encoding", "codecs", "storage_transformers")
_V3_PHYSICAL_KEYS: Final = ("shape", "data_type", *_V3_LAYOUT_KEYS)

# Crosswalk fields that are layout; the layout comparison judges them, not the crosswalk rows.
_LAYOUT_FIELDS: Final = frozenset(
    {
        *(f"zarr.json:{key}" for key in _V3_LAYOUT_KEYS),
        ".zarray:chunks",
        ".zarray:compressor",
        ".zarray:filters",
        ".zarray:order",
        ".zarray:dimension_separator",
    }
)

_V3_NUMERIC: Final = frozenset(
    {
        "bool",
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float16",
        "float32",
        "float64",
    }
)
_V3_TIME: Final[Mapping[str, str]] = {"numpy.datetime64": "M8", "numpy.timedelta64": "m8"}
# The fixed-width string types of zarr-python: the numpy kind and the bytes of one character.
_V3_FIXED_STRING: Final[Mapping[str, tuple[str, int]]] = {
    "null_terminated_bytes": ("S", 1),
    "fixed_length_utf32": ("<U", 4),
}
_FLOAT_TOKENS: Final[Mapping[str, float]] = {
    "NaN": math.nan,
    "Infinity": math.inf,
    "-Infinity": -math.inf,
}


class _Unreadable(ValueError):
    """A data type or fill value is outside what the comparison reads; the text says why."""


@dataclass(frozen=True)
class _Side:
    """One store, read in one format."""

    label: str
    uri: str
    fs: StorageFilesystem
    root: StorageUri
    zarr_format: int
    nodes: Mapping[str, NodeView]
    node_documents: Mapping[str, bytes]
    images: Mapping[str, bytes]
    problems: tuple[StrictDifference, ...]
    zarr_kwargs: Mapping[str, Any]


# --- JSON identity -----------------------------------------------------------


def _same(left: Any, right: Any) -> bool:
    """JSON identity: types match, floats compare by bits, lists and tuples alike."""
    if isinstance(left, list | tuple) and isinstance(right, list | tuple):
        return len(left) == len(right) and all(
            _same(a, b) for a, b in zip(left, right, strict=True)
        )
    if type(left) is not type(right):
        return False
    if isinstance(left, float):
        return struct.pack(">d", left) == struct.pack(">d", right)
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(_same(left[k], right[k]) for k in left)
    return bool(left == right)


def _name(path: str) -> str:
    return repr(path) if path else "the root"


def _show(value: Any) -> str:
    if value is ABSENT:
        return "<missing>"
    return json.dumps(value, ensure_ascii=False, allow_nan=True, default=str)


# --- reading a store in one format -------------------------------------------


def _formats_present(documents: Sequence[MetadataDocument]) -> set[int]:
    formats: set[int] = set()
    for document in documents:
        if document.kind in _V3_KINDS:
            formats.add(3)
        elif document.kind in _ZARR_KINDS:
            formats.add(2)
    return formats


def _problem(side_label: str, path: str, reason: str) -> StrictDifference:
    return StrictDifference(
        kind=StrictDifferenceKind.UNSUPPORTED,
        path=path,
        detail=f"In the {side_label} store, {reason}.",
    )


def _read_v3(
    label: str, documents: Sequence[MetadataDocument]
) -> tuple[dict[str, NodeView], dict[str, bytes], dict[str, bytes], list[StrictDifference]]:
    nodes: dict[str, NodeView] = {}
    node_documents: dict[str, bytes] = {}
    images: dict[str, bytes] = {}
    problems: list[StrictDifference] = []
    for document in documents:
        if document.kind not in _V3_KINDS:
            continue
        node = posixpath.dirname(document.path)
        if document.kind == MetadataDocumentKind.V3_UNPARSED:
            problems.append(_problem(label, node, f"{document.path} is not a v3 node document"))
            continue
        try:
            view = parse_node_document(document)
        except ValueError as exc:
            problems.append(_problem(label, node, f"{document.path} cannot be read: {exc}"))
            continue
        nodes[view.path] = view
        node_documents[document.path] = document.raw
        if view.node_type == "group" and view.document.get(_CONSOLIDATED_KEY) is not None:
            images[view.path] = document.raw
    return nodes, node_documents, images, problems


def _read_v2(
    label: str, documents: Sequence[MetadataDocument]
) -> tuple[dict[str, NodeView], dict[str, bytes], dict[str, bytes], list[StrictDifference]]:
    attrs = {
        posixpath.dirname(document.path): document
        for document in documents
        if document.kind == MetadataDocumentKind.V2_ATTRS
    }
    nodes: dict[str, NodeView] = {}
    node_documents: dict[str, bytes] = {}
    images: dict[str, bytes] = {}
    problems: list[StrictDifference] = []
    for document in documents:
        node = posixpath.dirname(document.path)
        if document.kind == MetadataDocumentKind.V2_CONSOLIDATED:
            images[node] = document.raw
            continue
        if document.kind not in _V2_NODE_KINDS:
            continue
        if node in nodes:
            problems.append(_problem(label, node, f"node {node!r} holds both .zarray and .zgroup"))
            continue
        node_attrs = attrs.get(node)
        try:
            view = parse_node_document(document, attrs=node_attrs)
        except ValueError as exc:
            problems.append(_problem(label, node, f"{document.path} cannot be read: {exc}"))
            continue
        nodes[node] = view
        node_documents[document.path] = document.raw
        if node_attrs is not None:
            node_documents[node_attrs.path] = node_attrs.raw
    return nodes, node_documents, images, problems


def _load_side(
    label: str, uri: str, storage_config: StorageConfig, zarr_format: int | None
) -> _Side:
    if zarr_format not in (None, 2, 3):
        raise ValueError(f"zarr_format must be 2, 3 or None, got {zarr_format!r}")
    fs, root = create_filesystem_for_uri(uri, storage_config, format="zarr")
    documents = [
        document
        for document in enumerate_metadata_documents(fs, root)
        if document.kind in _ZARR_KINDS
    ]
    resolved = zarr_format
    if resolved is None:
        formats = _formats_present(documents)
        if len(formats) > 1:
            raise ConfigurationError(
                Message(
                    "The Zarr store {product_uri!r} holds both v2 and v3 metadata; a strict "
                    "comparison reads one format per store, so name it.",
                    product_uri=uri,
                )
            )
        resolved = formats.pop() if formats else 3
    reader = _read_v3 if resolved == 3 else _read_v2
    nodes, node_documents, images, problems = reader(label, documents)
    if "" not in nodes:
        raise FileNotFoundError(f"Missing Zarr v{resolved} store metadata at {root.to_str()}")
    handle = create_zarr_store(uri=uri, storage_config=storage_config, mode="r")
    return _Side(
        label=label,
        uri=uri,
        fs=fs,
        root=root,
        zarr_format=resolved,
        nodes=nodes,
        node_documents=node_documents,
        images=images,
        problems=tuple(problems),
        zarr_kwargs=handle.zarr_kwargs(),
    )


# --- metadata semantics ------------------------------------------------------


def _decoded_dtype(view: NodeView) -> np.dtype[Any]:
    """The little-endian dtype the array decodes to, or raise `_Unreadable`."""
    if view.zarr_format == 3:
        data_type = view.document.get("data_type", ABSENT)
        if isinstance(data_type, str) and data_type in _V3_NUMERIC:
            return np.dtype(data_type).newbyteorder("<")
        if isinstance(data_type, dict) and data_type.get("name") in _V3_TIME:
            configuration = data_type.get("configuration")
            if isinstance(configuration, dict):
                unit = configuration.get("unit")
                scale = configuration.get("scale_factor")
                if isinstance(unit, str) and isinstance(scale, int) and not isinstance(scale, bool):
                    try:
                        return np.dtype(f"<{_V3_TIME[data_type['name']]}[{scale}{unit}]")
                    except TypeError:
                        pass
        if isinstance(data_type, dict) and data_type.get("name") in _V3_FIXED_STRING:
            code, width = _V3_FIXED_STRING[data_type["name"]]
            configuration = data_type.get("configuration")
            length = configuration.get("length_bytes") if isinstance(configuration, dict) else None
            if (
                isinstance(length, int)
                and not isinstance(length, bool)
                and length > 0
                and length % width == 0
            ):
                return np.dtype(f"{code}{length // width}")
        raise _Unreadable(
            f"data_type {_show(data_type)} is not a numeric, time or fixed-width string type"
        )
    code = view.document.get("dtype", ABSENT)
    if isinstance(code, str):
        try:
            dtype = np.dtype(code)
        except TypeError:
            dtype = None
        if dtype is not None and dtype.kind in "biufmM" and dtype.fields is None:
            return dtype.newbyteorder("<")
        if dtype is not None and dtype.kind in "SU" and dtype.itemsize > 0:
            return dtype.newbyteorder("<") if dtype.kind == "U" else dtype
    raise _Unreadable(f"dtype {_show(code)} is not a numeric, time or fixed-width string type")


def _fill_bytes(dtype: np.dtype[Any], value: Any) -> bytes | None:
    """The little-endian bytes of a JSON fill value; ``None`` for a v2 null fill."""
    if value is None:
        return None
    if dtype.kind == "b" and isinstance(value, bool):
        return np.asarray(value, dtype=dtype).tobytes()
    if dtype.kind in "iu" and isinstance(value, int) and not isinstance(value, bool):
        info = np.iinfo(dtype)
        if info.min <= value <= info.max:
            return np.asarray(value, dtype=dtype).tobytes()
    if dtype.kind == "f":
        if isinstance(value, str) and value in _FLOAT_TOKENS:
            return np.asarray(_FLOAT_TOKENS[value], dtype=dtype).tobytes()
        if isinstance(value, str) and value.startswith("0x"):
            try:
                digits = bytes.fromhex(value[2:])
            except ValueError:
                digits = b""
            if len(digits) == dtype.itemsize:
                # A v3 hex fill spells the bytes big-endian.
                return digits[::-1]
        if isinstance(value, int | float) and not isinstance(value, bool):
            try:
                number = float(value)
            except OverflowError:
                number = math.copysign(math.inf, value)
            with np.errstate(over="ignore"):
                return np.asarray(number, dtype=dtype).tobytes()
    if dtype.kind in "mM":
        int64 = np.iinfo(np.int64)
        if value == "NaT":
            return np.asarray(int64.min, dtype=np.int64).tobytes()
        if (
            isinstance(value, int)
            and not isinstance(value, bool)
            and int64.min <= value <= int64.max
        ):
            return np.asarray(value, dtype=np.int64).tobytes()
    if dtype.kind == "S" and isinstance(value, str):
        # zarr spells a bytes fill in base64, in v2 and in v3.
        try:
            raw = base64.b64decode(value, validate=True)
        except (binascii.Error, ValueError):
            raw = None
        if raw is not None and len(raw) <= dtype.itemsize:
            return raw.ljust(dtype.itemsize, b"\x00")
    if dtype.kind == "U" and isinstance(value, str) and len(value) * 4 <= dtype.itemsize:
        return np.asarray(value, dtype=dtype).tobytes()
    raise _Unreadable(f"fill_value {_show(value)} is not a valid {dtype.name} value")


def _attributes(view: NodeView) -> Any:
    """The node's attributes, ``{}`` when it stores none, without a v2 ``_ARRAY_DIMENSIONS``."""
    attributes = {} if view.attributes is ABSENT else view.attributes
    if view.zarr_format == 2 and view.node_type == "array" and isinstance(attributes, dict):
        attributes = {k: v for k, v in attributes.items() if k != _V2_DIMENSIONS_ATTR}
    return attributes


def _attribute_differences(
    path: str, left: Any, right: Any, *, row: str | None = None, field: str | None = None
) -> list[StrictDifference]:
    kind = StrictDifferenceKind.ATTRIBUTES
    if not isinstance(left, dict) or not isinstance(right, dict):
        if _same(left, right):
            return []
        detail = f"The attributes of {_name(path)} differ: {_show(left)} and {_show(right)}."
        return [StrictDifference(kind, path, detail, field=field, a=left, b=right, row=row)]
    differences: list[StrictDifference] = []
    for key in sorted(left.keys() | right.keys()):
        a_value = left.get(key, ABSENT)
        b_value = right.get(key, ABSENT)
        if a_value is not ABSENT and b_value is not ABSENT and _same(a_value, b_value):
            continue
        detail = (
            f"Attribute {key!r} of {_name(path)} differs: {_show(a_value)} and {_show(b_value)}."
        )
        differences.append(
            StrictDifference(kind, path, detail, field=key, a=a_value, b=b_value, row=row)
        )
    return differences


def _dimension_names(view: NodeView) -> Any:
    names = view.dimension_names
    return None if names is ABSENT else names


def _same_format_differences(left: NodeView, right: NodeView) -> list[StrictDifference]:
    """Semantic differences between two nodes of one format."""
    path = left.path
    differences = _attribute_differences(path, _attributes(left), _attributes(right))
    if left.node_type != "array":
        return differences
    a_shape, b_shape = left.document.get("shape", ABSENT), right.document.get("shape", ABSENT)
    if not _same(a_shape, b_shape):
        differences.append(
            StrictDifference(
                StrictDifferenceKind.SHAPE,
                path,
                f"The shape of {_name(path)} differs: {_show(a_shape)} and {_show(b_shape)}.",
                a=a_shape,
                b=b_shape,
            )
        )
    a_names, b_names = _dimension_names(left), _dimension_names(right)
    if not _same(a_names, b_names):
        differences.append(
            StrictDifference(
                StrictDifferenceKind.DIMENSION_NAMES,
                path,
                f"The dimension names of {_name(path)} differ: {_show(a_names)} and {_show(b_names)}.",
                a=a_names,
                b=b_names,
            )
        )
    try:
        a_dtype, b_dtype = _decoded_dtype(left), _decoded_dtype(right)
    except _Unreadable:
        return differences  # The value pass reports the unreadable data type.
    if a_dtype != b_dtype:
        differences.append(
            StrictDifference(
                StrictDifferenceKind.DTYPE,
                path,
                f"The data type of {_name(path)} differs: {a_dtype} and {b_dtype}.",
                a=str(a_dtype),
                b=str(b_dtype),
            )
        )
        return differences
    a_raw, b_raw = left.fill_value, right.fill_value
    try:
        a_fill_bytes, b_fill_bytes = _fill_bytes(a_dtype, a_raw), _fill_bytes(b_dtype, b_raw)
    except _Unreadable as exc:
        differences.append(
            StrictDifference(
                StrictDifferenceKind.UNSUPPORTED,
                path,
                f"The fill of {_name(path)} is unread: {exc}.",
            )
        )
        return differences
    if a_fill_bytes != b_fill_bytes:
        differences.append(
            StrictDifference(
                StrictDifferenceKind.FILL,
                path,
                f"The fill of {_name(path)} differs in its bytes: {_show(a_raw)} and {_show(b_raw)}.",
                a=a_raw,
                b=b_raw,
            )
        )
    return differences


def _field_kind(name: str) -> StrictDifferenceKind:
    if name in {".zattrs", "zarr.json:attributes"}:
        return StrictDifferenceKind.ATTRIBUTES
    if name in {f".zattrs:{_V2_DIMENSIONS_ATTR}", "zarr.json:dimension_names"}:
        return StrictDifferenceKind.DIMENSION_NAMES
    if name.endswith(":fill_value"):
        return StrictDifferenceKind.FILL
    if name.endswith(":shape"):
        return StrictDifferenceKind.SHAPE
    if name.endswith((":dtype", ":data_type")):
        return StrictDifferenceKind.DTYPE
    return StrictDifferenceKind.PROJECTION


def _with_layout_of(source: NodeView, target: NodeView) -> NodeView:
    """The v3 source with the layout keys of the v2 target's v3 projection.

    Layout is judged by the layout comparison, so the crosswalk rows then judge the
    semantic fields only, and a layout the v2 target no longer has refuses nothing.
    """
    (projected,) = to_v3(target).documents.values()
    document = {key: value for key, value in source.document.items() if key not in _V3_LAYOUT_KEYS}
    document.update({key: projected[key] for key in _V3_LAYOUT_KEYS if key in projected})
    physical = {key: document[key] for key in _V3_PHYSICAL_KEYS if key in document}
    return dataclasses.replace(source, document=document, physical=physical)


def _crosswalk_differences(source: NodeView, target: NodeView) -> list[StrictDifference]:
    """Semantic differences between a node and its other-format view, judged row by row."""
    path = source.path
    try:
        if source.zarr_format == 3 and source.node_type == "array":
            source = _with_layout_of(source, target)
        check = check_rows(source, target)
    except CrosswalkRefusedError as exc:
        return [
            StrictDifference(
                StrictDifferenceKind.PROJECTION, path, str(refusal.message), row=refusal.row
            )
            for refusal in exc.refusals
        ]
    differences: list[StrictDifference] = []
    for verdict in check.checks:
        if verdict.holds or verdict.field in _LAYOUT_FIELDS:
            continue
        kind = _field_kind(verdict.field)
        if kind == StrictDifferenceKind.ATTRIBUTES:
            found = {} if verdict.found is ABSENT else verdict.found
            differences.extend(
                _attribute_differences(path, verdict.expected, found, row=verdict.row)
            )
            continue
        detail = (
            f"{verdict.field} of {_name(path)} is {_show(verdict.found)}; crosswalk row "
            f"{verdict.row} gives {_show(verdict.expected)}."
        )
        differences.append(
            StrictDifference(
                kind,
                path,
                detail,
                field=verdict.field,
                a=verdict.expected,
                b=verdict.found,
                row=verdict.row,
            )
        )
    for name in check.undeclared:
        if name in _LAYOUT_FIELDS:
            continue
        differences.append(
            StrictDifference(
                StrictDifferenceKind.PROJECTION,
                path,
                f"{name} of {_name(path)} is written by no crosswalk row.",
                field=name,
            )
        )
    return differences


# --- layout -------------------------------------------------------------------


def _v3_layout(document: Mapping[str, Any], zarr_format: int) -> StoredLayout:
    facts = read_codec_chain(document.get("codecs"), document.get("chunk_grid"))
    chunks = tuple(facts.chunks) if isinstance(facts.chunks, list) else ()
    if not facts.sharded:
        return StoredLayout(
            zarr_format=zarr_format,
            chunks=chunks,
            shards=None,
            codecs=facts.codecs or (),
            chunk_key_encoding=document.get("chunk_key_encoding"),
        )
    shard_index = dict(facts.shard_options)
    if facts.codecs_after_sharding:
        shard_index["codecs_after_sharding"] = list(facts.codecs_after_sharding)
    return StoredLayout(
        zarr_format=zarr_format,
        chunks=chunks,
        shards=tuple(facts.shards) if isinstance(facts.shards, list) else (),
        codecs=facts.codecs or (),
        chunk_key_encoding=document.get("chunk_key_encoding"),
        shard_index=shard_index,
    )


def _stored_layout(view: NodeView) -> StoredLayout:
    if view.zarr_format == 3:
        return _v3_layout(view.document, 3)
    try:
        (projected,) = to_v3(view).documents.values()
    except CrosswalkRefusedError:
        chunks = view.document.get("chunks")
        separator = view.document.get("dimension_separator") or "."
        return StoredLayout(
            zarr_format=2,
            chunks=tuple(chunks) if isinstance(chunks, list) else (),
            shards=None,
            codecs=(
                {
                    "filters": view.document.get("filters"),
                    "compressor": view.document.get("compressor"),
                },
            ),
            chunk_key_encoding={"name": "v2", "configuration": {"separator": separator}},
        )
    return _v3_layout(projected, 2)


def _layout_differences(
    path: str, left: StoredLayout, right: StoredLayout
) -> list[LayoutDifference]:
    return [
        LayoutDifference(path, item.name, getattr(left, item.name), getattr(right, item.name))
        for item in dataclasses.fields(StoredLayout)
        if not _same(getattr(left, item.name), getattr(right, item.name))
    ]


def _expected_layout_differences(
    side: _Side, expected: Mapping[str, StoredLayout]
) -> list[StrictDifference]:
    arrays = {path: view for path, view in side.nodes.items() if view.node_type == "array"}
    differences: list[StrictDifference] = []
    for path in sorted(arrays.keys() | expected.keys()):
        if path not in arrays:
            detail = f"The expected layout names array {_name(path)}, which the {side.label} store lacks."
            differences.append(StrictDifference(StrictDifferenceKind.LAYOUT, path, detail))
            continue
        if path not in expected:
            detail = f"The expected layout has no entry for array {_name(path)}."
            differences.append(StrictDifference(StrictDifferenceKind.LAYOUT, path, detail))
            continue
        for item in _layout_differences(path, expected[path], _stored_layout(arrays[path])):
            detail = (
                f"Layout field {item.field} of {_name(path)} holds {_show(item.b)}; the "
                f"expected layout gives {_show(item.a)}."
            )
            differences.append(
                StrictDifference(
                    StrictDifferenceKind.LAYOUT,
                    path,
                    detail,
                    field=item.field,
                    a=item.a,
                    b=item.b,
                )
            )
    return differences


# --- values -------------------------------------------------------------------


def _slabs(
    shape: tuple[int, ...], chunks: tuple[int, ...], itemsize: int, budget: int
) -> Iterator[tuple[slice, ...]]:
    """Yield chunk-aligned boxes that tile *shape*, each at most *budget* bytes.

    A box grows from one chunk, trailing axis first, by whole chunks while it stays
    within the budget. A single chunk larger than the budget is the floor.
    """
    if not shape:
        yield ()
        return
    if any(size == 0 for size in shape):
        return
    units = [
        max(1, min(int(chunks[axis]) if axis < len(chunks) else 1, size))
        for axis, size in enumerate(shape)
    ]
    block = list(units)
    for axis in reversed(range(len(shape))):
        other = itemsize * math.prod(block[i] for i in range(len(shape)) if i != axis)
        steps = max(1, (budget // other) // units[axis])
        block[axis] = min(shape[axis], steps * units[axis])
    ranges = [range(0, size, step) for size, step in zip(shape, block, strict=True)]
    for starts in itertools.product(*ranges):
        yield tuple(
            slice(start, min(start + step, size))
            for start, step, size in zip(starts, block, shape, strict=True)
        )


def _canonical(values: Any, dtype: np.dtype[Any]) -> np.ndarray[Any, Any]:
    """The values as a C-contiguous little-endian array of the same shape, a scalar included."""
    if dtype.kind in "SU" and np.ndim(values) == 0:
        # Zarr infers a scalar string's width from its value, so pad it to the declared width.
        array = np.asarray(values, dtype=dtype)
    else:
        array = np.asarray(values).astype(dtype, casting="equiv", copy=False)
    # np.ascontiguousarray would turn a 0-d array into shape (1,).
    return array if array.flags.c_contiguous else array.copy(order="C")


_KIND_ORDER: Final = (
    StrictDifferenceKind.VALUE,
    StrictDifferenceKind.BYTE_ORDER,
    StrictDifferenceKind.SIGNED_ZERO,
    StrictDifferenceKind.NAN_PAYLOAD,
)
_KIND_TEXT: Final[Mapping[StrictDifferenceKind, str]] = {
    StrictDifferenceKind.VALUE: "value",
    StrictDifferenceKind.BYTE_ORDER: "byte order (a wrong-endian view)",
    StrictDifferenceKind.SIGNED_ZERO: "the sign of a zero",
    StrictDifferenceKind.NAN_PAYLOAD: "NaN payload",
}


@dataclass
class _Tally:
    count: int
    index: tuple[int, ...]
    a: str
    b: str


def _block_masks(
    a_values: np.ndarray[Any, Any], b_values: np.ndarray[Any, Any]
) -> tuple[np.ndarray[Any, Any], np.ndarray[Any, Any], list[np.ndarray[Any, Any]]]:
    """The byte rows of one flat block, and one mask per kind in `_KIND_ORDER`.

    Each differing element lands in one kind: NaN payload, then signed zero, then
    byte order, then value.
    """
    itemsize = a_values.dtype.itemsize
    a_bytes = a_values.view(np.uint8).reshape(-1, itemsize)
    b_bytes = b_values.view(np.uint8).reshape(-1, itemsize)
    rest = (a_bytes != b_bytes).any(axis=1)
    nan_payload = np.zeros_like(rest)
    signed_zero = np.zeros_like(rest)
    if a_values.dtype.kind == "f":
        nan_payload = rest & np.isnan(a_values) & np.isnan(b_values)
        rest &= ~nan_payload
        signed_zero = rest & (a_values == 0) & (b_values == 0)
        rest &= ~signed_zero
    byte_order = np.zeros_like(rest)
    # A wrong-endian view of U swaps the bytes inside each 4-byte character, not the whole
    # item, so the whole-item check does not apply. S has no byte order.
    if itemsize > 1 and a_values.dtype.kind not in "SU":
        byte_order = rest & (a_bytes == b_bytes[:, ::-1]).all(axis=1)
        rest &= ~byte_order
    return a_bytes, b_bytes, [rest, byte_order, signed_zero, nan_payload]


def _classify(
    tallies: dict[StrictDifferenceKind, _Tally],
    starts: tuple[int, ...],
    left: np.ndarray[Any, Any],
    right: np.ndarray[Any, Any],
) -> None:
    """Count the differing elements of one slab by kind; keep the first of each.

    The slab is read in flat blocks of at most `_CLASSIFY_BLOCK_BYTES` per store, so
    memory stays bounded however many elements differ.
    """
    left_flat, right_flat = left.reshape(-1), right.reshape(-1)
    step = max(1, _CLASSIFY_BLOCK_BYTES // left.dtype.itemsize)
    for offset in range(0, left_flat.size, step):
        a_values = left_flat[offset : offset + step]
        b_values = right_flat[offset : offset + step]
        if np.array_equal(a_values.view(np.uint8), b_values.view(np.uint8)):
            continue
        a_bytes, b_bytes, masks = _block_masks(a_values, b_values)
        for kind, mask in zip(_KIND_ORDER, masks, strict=True):
            count = int(np.count_nonzero(mask))
            if count == 0:
                continue
            tally = tallies.get(kind)
            if tally is not None:
                tally.count += count
                continue
            first = int(np.argmax(mask))
            local = np.unravel_index(offset + first, left.shape)
            tallies[kind] = _Tally(
                count=count,
                index=tuple(
                    int(start + position) for start, position in zip(starts, local, strict=True)
                ),
                a=a_bytes[first].tobytes().hex(),
                b=b_bytes[first].tobytes().hex(),
            )


def _value_differences(
    path: str,
    left: Any,
    right: Any,
    dtype: np.dtype[Any],
    chunks: tuple[int, ...],
    slab_bytes: int,
) -> list[StrictDifference]:
    shape = tuple(int(size) for size in left.shape)
    tallies: dict[StrictDifferenceKind, _Tally] = {}
    for index in _slabs(shape, chunks, dtype.itemsize, slab_bytes):
        left_values = _canonical(left[index] if index else left[...], dtype)
        right_values = _canonical(right[index] if index else right[...], dtype)
        _classify(tallies, tuple(item.start for item in index), left_values, right_values)
        # Free both slabs before the next read, so no more than one slab per store is held.
        del left_values, right_values
    differences: list[StrictDifference] = []
    for kind in reversed(_KIND_ORDER):
        tally = tallies.get(kind)
        if tally is None:
            continue
        detail = (
            f"Elements of {_name(path)} differ by {_KIND_TEXT[kind]}: {tally.count}, the first "
            f"at {tally.index}."
        )
        differences.append(
            StrictDifference(
                kind, path, detail, a=tally.a, b=tally.b, count=tally.count, index=tally.index
            )
        )
    return differences


def _missing_chunks(side: _Side, view: NodeView) -> StrictDifference | None:
    """A v2 null fill leaves an absent chunk undefined, so every chunk must be stored."""
    shape, chunks = view.document.get("shape"), view.document.get("chunks")
    if not isinstance(shape, list) or not isinstance(chunks, list) or len(shape) != len(chunks):
        return None
    separator = view.document.get("dimension_separator") or "."
    grid = [-(-int(size) // max(int(step), 1)) for size, step in zip(shape, chunks, strict=True)]
    if any(count == 0 for count in grid):
        return None
    expected = {separator.join(str(i) for i in key) for key in itertools.product(*map(range, grid))}
    if not shape:
        expected = {"0"}
    array_uri = side.root.join(view.path)
    prefix = array_uri.path.rstrip("/") + "/"
    present = {entry.path.removeprefix(prefix) for entry in side.fs.find(array_uri)}
    missing = sorted(expected - present)
    if not missing:
        return None
    detail = (
        f"In the {side.label} store, chunks of {_name(view.path)} are absent under a null v2 "
        f"fill, so they read as undefined: {len(missing)}, the first {missing[0]!r}."
    )
    return StrictDifference(
        StrictDifferenceKind.MISSING_CHUNK, view.path, detail, count=len(missing)
    )


def _open_array(side: _Side, path: str) -> Any:
    import zarr

    return zarr.open_array(
        **side.zarr_kwargs, path=path, mode="r", zarr_format=cast(Any, side.zarr_format)
    )


def _array_differences(
    a: _Side, b: _Side, path: str, slab_bytes: int
) -> tuple[list[StrictDifference], list[LayoutDifference]]:
    left, right = a.nodes[path], b.nodes[path]
    if left.zarr_format == right.zarr_format:
        differences = _same_format_differences(left, right)
    else:
        differences = _crosswalk_differences(left, right)
    a_layout, b_layout = _stored_layout(left), _stored_layout(right)
    layout = _layout_differences(path, a_layout, b_layout)

    for side, view in ((a, left), (b, right)):
        if view.zarr_format == 2 and view.fill_value is None:
            missing = _missing_chunks(side, view)
            if missing is not None:
                differences.append(missing)

    dtypes: list[np.dtype[Any]] = []
    for side, view in ((a, left), (b, right)):
        try:
            dtypes.append(_decoded_dtype(view))
        except _Unreadable as exc:
            differences.append(_problem(side.label, path, f"array {_name(path)} is unread: {exc}"))
    shapes_equal = _same(left.document.get("shape"), right.document.get("shape"))
    if len(dtypes) == 2 and dtypes[0] == dtypes[1] and shapes_equal:
        differences.extend(
            _value_differences(
                path,
                _open_array(a, path),
                _open_array(b, path),
                dtypes[0],
                a_layout.chunks,
                slab_bytes,
            )
        )
    return differences, layout


# --- consolidated images ------------------------------------------------------


_EMPTY_INLINE_IMAGE: Final[Mapping[str, Any]] = {
    "kind": "inline",
    "must_understand": False,
    "metadata": {},
}


def _reader_entry(entry: Any, zarr_format: int) -> Any:
    """An image entry without the parts producers spell differently and readers ignore.

    An empty inline image on a child group, and empty v3 attributes, read as absent.
    """
    if not isinstance(entry, dict):
        return entry
    entry = dict(entry)
    nested = entry.get(_CONSOLIDATED_KEY, ABSENT)
    if nested is None or (nested is not ABSENT and _same(nested, dict(_EMPTY_INLINE_IMAGE))):
        del entry[_CONSOLIDATED_KEY]
    if zarr_format == 3 and _same(entry.get("attributes", ABSENT), {}):
        del entry["attributes"]
    return entry


def _split_image(image: Any, zarr_format: int) -> tuple[Any, dict[str, Any]]:
    """The image without its entries, and its entries as a reader sees them.

    zarr-python 2 writes no ``.zattrs`` entry for a node without attributes and no
    image into a child ``.zgroup`` entry; zarr-python 3 writes both, empty. Both
    forms read alike, so an empty ``.zattrs`` entry and an empty child image drop.
    """
    if not isinstance(image, dict):
        return image, {}
    header = dict(image)
    holder = header
    if zarr_format == 3:
        inline = header.get(_CONSOLIDATED_KEY)
        if not isinstance(inline, dict):
            return header, {}
        holder = header[_CONSOLIDATED_KEY] = dict(inline)
    entries = holder.pop("metadata", ABSENT)
    if not isinstance(entries, dict):
        holder["metadata"] = entries
        return header, {}
    readable: dict[str, Any] = {}
    for name, entry in entries.items():
        if zarr_format == 2 and posixpath.basename(name) == ".zattrs" and _same(entry, {}):
            continue
        readable[name] = _reader_entry(entry, zarr_format)
    return header, readable


def _image_differences(side: _Side) -> list[StrictDifference]:
    differences: list[StrictDifference] = []
    for node, raw in sorted(side.images.items()):
        prefix = f"{node}/" if node else ""
        subtree = {
            path.removeprefix(prefix): document
            for path, document in side.node_documents.items()
            if path.startswith(prefix)
        }
        where = posixpath.join(node, "zarr.json" if side.zarr_format == 3 else ".zmetadata")
        try:
            rebuilt = json.loads(build_consolidated_image(subtree, side.zarr_format))
        except ValueError as exc:
            detail = (
                f"In the {side.label} store, the consolidated image {where} cannot be rebuilt "
                f"from its documents: {exc}."
            )
            differences.append(
                StrictDifference(StrictDifferenceKind.CONSOLIDATED_IMAGE, node, detail)
            )
            continue
        stored_header, stored_entries = _split_image(json.loads(raw), side.zarr_format)
        rebuilt_header, rebuilt_entries = _split_image(rebuilt, side.zarr_format)
        stale = sorted(
            key
            for key in stored_entries.keys() | rebuilt_entries.keys()
            if not _same(stored_entries.get(key, ABSENT), rebuilt_entries.get(key, ABSENT))
        )
        if not stale and _same(stored_header, rebuilt_header):
            continue
        named = ", ".join(repr(posixpath.join(node, key)) for key in stale) or "its header"
        detail = (
            f"In the {side.label} store, the consolidated image {where} differs from a rebuild "
            f"of its documents at {named}."
        )
        differences.append(
            StrictDifference(
                StrictDifferenceKind.CONSOLIDATED_IMAGE, node, detail, field=where, count=len(stale)
            )
        )
    return differences


# --- entry point --------------------------------------------------------------


def _storage_config(
    storage_type: str, storage_driver: str, anonymous: bool, driver: StorageDriverConfig | None
) -> StorageConfig:
    """Build the storage configuration of both stores; refuse a *driver* that contradicts the flags."""
    if driver is None:
        return StorageConfig(
            storage_type=storage_type, storage_driver=storage_driver, anonymous=anonymous
        )
    if driver.driver != storage_driver or driver.anonymous != anonymous:
        raise ValueError(
            f"driver names driver {driver.driver!r} with anonymous={driver.anonymous}, but the "
            f"comparison names {storage_driver!r} with anonymous={anonymous}"
        )
    credentials = driver.credentials
    return StorageConfig(
        storage_type=storage_type,
        endpoint_url=driver.endpoint_url,
        access_key=None if credentials is None else credentials.access_key,
        secret_key=None if credentials is None else credentials.secret_key,
        region=driver.region,
        path_style=driver.path_style,
        storage_driver=storage_driver,
        anonymous=anonymous,
    )


def _missing_node(path: str, view: NodeView, missing_from: str) -> StrictDifference:
    is_array = view.node_type == "array"
    kind = StrictDifferenceKind.MISSING_ARRAY if is_array else StrictDifferenceKind.MISSING_GROUP
    detail = f"The {view.node_type} {_name(path)} is missing from the {missing_from} store."
    return StrictDifference(kind, path, detail)


def strict_compare_zarr_stores(
    a_uri: str,
    b_uri: str,
    *,
    storage_type: str,
    storage_driver: str,
    anonymous: bool = False,
    driver: StorageDriverConfig | None = None,
    a_format: int | None = None,
    b_format: int | None = None,
    expected_layout: Mapping[str, StoredLayout] | None = None,
    slab_bytes: int = STRICT_COMPARE_SLAB_BYTES,
) -> StrictCompareReport:
    """Compare two Zarr stores bit for bit, each read in one explicit format.

    The comparison reads each store's documents as stored and opens every array in
    that store's format. It compares decoded values as uint8 views of little-endian
    slabs: a NaN payload, a signed zero and a byte-order change each differ, and an
    absent chunk reads as the fill. Dtype, fill bytes, attributes and dimension names
    must be equal; between a v2 and a v3 store each projected field must hold its
    crosswalk row instead, and a v2 array with a null fill must store every chunk.
    Each consolidated image must equal a rebuild from its own documents.

    Chunks, shards, codecs and key encoding are layout. Their differences land in
    ``layout_differences`` and fail nothing, unless *expected_layout* is given: then
    every array of the second store must match its entry exactly.

    The comparison buffers peak at about three slabs: one decoded slab per store and a
    byte-order copy; the store library's read buffers are not counted.
    Differences are classified in 8 MiB blocks, so their number adds no memory.
    Measured at the default slab with every value different: 320 MiB peak for uint8
    stores, 385 MiB for big-endian float32. A slab exceeds *slab_bytes* only when one
    chunk of the first store does.

    Args:
        a_uri: The first store's URI, the source of a projection.
        b_uri: The second store's URI.
        storage_type: Storage locality for both stores, ``"local"`` or ``"s3"``.
        storage_driver: Storage driver for both stores, ``"fsspec"`` or ``"obstore"``.
        anonymous: Read public S3 buckets without credentials.
        driver: The endpoint, credentials, region and path style for both stores.
            Its driver and anonymous flag must equal *storage_driver* and *anonymous*.
        a_format: The format to read the first store in, ``2`` or ``3``. ``None`` takes
            the one format the store holds.
        b_format: The format to read the second store in, as *a_format*.
        expected_layout: The layout each array of the second store must have, by array path.
        slab_bytes: Bound on the decoded bytes of one comparison slab per store.

    Returns:
        The report. ``report.equal`` is true when no difference fails the comparison.

    Raises:
        ConfigurationError: A store holds both formats and its format is ``None``.
        FileNotFoundError: A store has no root document in the format read.
        ValueError: A format is not 2, 3 or ``None``, *slab_bytes* is below 1, the
            storage configuration is invalid, or *driver* names another driver or
            anonymous flag.

    Examples:
        >>> report = strict_compare_zarr_stores(
        ...     "file:///data/source.zarr",
        ...     "file:///data/copy.zarr",
        ...     storage_type="local",
        ...     storage_driver="fsspec",
        ... )  # doctest: +SKIP
        >>> [difference.kind for difference in report.differences]  # doctest: +SKIP
        [<StrictDifferenceKind.NAN_PAYLOAD: 'nan_payload'>]
    """
    if slab_bytes < 1:
        raise ValueError(f"slab_bytes must be at least 1, got {slab_bytes!r}")
    storage_config = _storage_config(storage_type, storage_driver, anonymous, driver)
    storage_config.validate()
    a = _load_side("first", a_uri, storage_config, a_format)
    b = _load_side("second", b_uri, storage_config, b_format)

    differences: list[StrictDifference] = [*a.problems, *b.problems]
    layout_differences: list[LayoutDifference] = []
    arrays: list[str] = []
    for path in sorted(a.nodes.keys() | b.nodes.keys()):
        left, right = a.nodes.get(path), b.nodes.get(path)
        if left is None or right is None:
            missing_from = a.label if left is None else b.label
            differences.append(_missing_node(path, cast(NodeView, left or right), missing_from))
            continue
        if left.node_type != right.node_type:
            detail = (
                f"{_name(path)} is a {left.node_type} in the first store and a "
                f"{right.node_type} in the second."
            )
            differences.append(
                StrictDifference(
                    StrictDifferenceKind.NODE_TYPE,
                    path,
                    detail,
                    a=left.node_type,
                    b=right.node_type,
                )
            )
            continue
        if left.node_type == "group":
            if left.zarr_format == right.zarr_format:
                differences.extend(_same_format_differences(left, right))
            else:
                differences.extend(_crosswalk_differences(left, right))
            if (path in a.images) != (path in b.images):
                layout_differences.append(
                    LayoutDifference(path, "consolidated", path in a.images, path in b.images)
                )
            continue
        arrays.append(path)
        found, layout = _array_differences(a, b, path, slab_bytes)
        differences.extend(found)
        layout_differences.extend(layout)

    differences.extend(_image_differences(a))
    differences.extend(_image_differences(b))
    if expected_layout is not None:
        differences.extend(_expected_layout_differences(b, expected_layout))
    return StrictCompareReport(
        a_format=a.zarr_format,
        b_format=b.zarr_format,
        arrays=tuple(arrays),
        differences=tuple(differences),
        layout_differences=tuple(layout_differences),
    )
