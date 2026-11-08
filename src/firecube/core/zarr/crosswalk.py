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

"""The Zarr v2 and v3 metadata crosswalk, as a table of named rows.

A row preserves a value, projects it into the other format, or refuses a node
the other format cannot hold. `to_v3` and `to_v2` cross one node's view;
`check_rows` checks a crossed node against every row that applies. The module
reads and writes no store, and chunk bytes never change: the v3 document keeps
the v2 key encoding, and a v2 document needs v2 keys.
"""

from __future__ import annotations

import copy
import json
import math
import re
import struct
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Final

import numpy as np

from firecube.core.errors import ConfigurationError, Message
from firecube.core.zarr.metadata_documents import ABSENT, NodeView

__all__ = [
    "CROSSWALK_ROWS",
    "CrosswalkCheck",
    "CrosswalkDirection",
    "CrosswalkRefusal",
    "CrosswalkRefusedError",
    "CrosswalkResult",
    "CrosswalkRow",
    "RowAction",
    "RowCheck",
    "check_rows",
    "to_v2",
    "to_v3",
]


class CrosswalkDirection(StrEnum):
    """The direction a row crosses."""

    V2_TO_V3 = "v2_to_v3"
    V3_TO_V2 = "v3_to_v2"


class RowAction(StrEnum):
    """What a row does with the values it reads."""

    PRESERVE = "preserve"
    PROJECT = "project"
    REFUSE = "refuse"


@dataclass(frozen=True)
class CrosswalkRow:
    """One declared row of the crosswalk.

    A field is a document name and a key, such as ``.zarray:fill_value``; the
    attributes other than ``_ARRAY_DIMENSIONS`` are the field ``.zattrs`` or
    ``zarr.json:attributes``.

    Attributes:
        id: The row's stable name: ``<direction>.<name>``, or ``<direction>.refuse.<name>``.
        direction: The direction the row crosses.
        action: Whether the row preserves, projects or refuses.
        node_types: The node types the row applies to: ``"array"``, ``"group"`` or both.
        fields: The target fields the row writes. Empty for a refusal row.
        rule: The rule the row applies, in one sentence.
    """

    id: str
    direction: CrosswalkDirection
    action: RowAction
    node_types: tuple[str, ...]
    fields: tuple[str, ...]
    rule: str
    refuse: Callable[[NodeView], str | None] | None = field(default=None, repr=False, compare=False)
    project: Callable[[NodeView], Mapping[str, Any] | None] | None = field(
        default=None, repr=False, compare=False
    )


@dataclass(frozen=True)
class CrosswalkRefusal:
    """One reason a node cannot cross.

    Attributes:
        row: The id of the refusal row.
        path: The node path, ``""`` for the root.
        message: The refusal sentence, with the node path as a fact.
    """

    row: str
    path: str
    message: Message


class CrosswalkRefusedError(ConfigurationError):
    """A node cannot cross into the other Zarr format.

    The message lists every refusal of the node.

    Attributes:
        refusals: Each refusal, in row order.
    """

    def __init__(self, refusals: Iterable[CrosswalkRefusal]) -> None:
        """Build the error from the node's refusals.

        Args:
            refusals: At least one refusal.
        """
        self.refusals = tuple(refusals)
        super().__init__(Message.join(" ", (refusal.message for refusal in self.refusals)))

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), (self.refusals,), self.__dict__)


@dataclass(frozen=True)
class CrosswalkResult:
    """The documents of one node in the target format.

    Attributes:
        path: The node path, ``""`` for the root.
        zarr_format: The target format, ``3`` or ``2``.
        documents: Store-relative document path to parsed content.
        rows: The ids of the rows that wrote the documents, in row order.
        requires_every_chunk: True when a v2 null fill came in or went out. The
            fill then never reads, so every chunk of the array must be stored;
            the caller checks that, or writes them, or refuses.
    """

    path: str
    zarr_format: int
    documents: Mapping[str, Mapping[str, Any]]
    rows: tuple[str, ...]
    requires_every_chunk: bool

    def encoded(self) -> dict[str, bytes]:
        """Return each document as the UTF-8 JSON bytes to store, by document path."""
        return {path: _dump(content) for path, content in self.documents.items()}


@dataclass(frozen=True)
class RowCheck:
    """The verdict of one row on one field of a crossed node.

    Attributes:
        row: The row id.
        field: The target field.
        expected: The value the row gives the field from the source.
        found: The target's value, or ``ABSENT`` when the target lacks the field.
        holds: Whether ``found`` is identical to ``expected``, float bits and JSON types included.
    """

    row: str
    field: str
    expected: Any
    found: Any
    holds: bool


@dataclass(frozen=True)
class CrosswalkCheck:
    """Every row's verdict on a crossed node.

    Attributes:
        checks: One verdict per field a row writes, in row order.
        undeclared: The target fields that no row writes, sorted.
        requires_every_chunk: As in `CrosswalkResult`; metadata cannot show chunk presence.
    """

    checks: tuple[RowCheck, ...]
    undeclared: tuple[str, ...]
    requires_every_chunk: bool

    @property
    def holds(self) -> bool:
        """Whether every row holds and no target field is undeclared."""
        return not self.undeclared and all(check.holds for check in self.checks)


_V2_DIMENSIONS_ATTR: Final = "_ARRAY_DIMENSIONS"
_CONSOLIDATED_KEY: Final = "consolidated_metadata"
_INT64_MIN: Final = -(2**63)
_NAN_TOKENS: Final = frozenset({"NaN", "Infinity", "-Infinity"})

_V2_ARRAY_REQUIRED: Final = (
    "zarr_format",
    "shape",
    "chunks",
    "dtype",
    "compressor",
    "fill_value",
    "order",
    "filters",
)
_V2_ARRAY_KEYS: Final = frozenset({*_V2_ARRAY_REQUIRED, "dimension_separator"})
_V2_GROUP_KEYS: Final = frozenset({"zarr_format"})
_V3_ARRAY_REQUIRED: Final = (
    "zarr_format",
    "node_type",
    "shape",
    "data_type",
    "chunk_grid",
    "chunk_key_encoding",
    "fill_value",
    "codecs",
)
_V3_ARRAY_KEYS: Final = frozenset(
    {*_V3_ARRAY_REQUIRED, "attributes", "dimension_names", "storage_transformers"}
)
_V3_GROUP_KEYS: Final = frozenset({"zarr_format", "node_type", "attributes"})

# Document key order as zarr-python 3.2.1 writes it.
_V3_ARRAY_ORDER: Final = (
    "shape",
    "data_type",
    "chunk_grid",
    "chunk_key_encoding",
    "fill_value",
    "codecs",
    "attributes",
    "dimension_names",
    "zarr_format",
    "node_type",
    "storage_transformers",
)
_V3_GROUP_ORDER: Final = ("attributes", "zarr_format", "node_type")
_V2_ARRAY_ORDER: Final = (
    "shape",
    "chunks",
    "dtype",
    "fill_value",
    "order",
    "filters",
    "dimension_separator",
    "compressor",
    "zarr_format",
)

_V3_NUMERIC: Final[Mapping[str, str]] = {
    "bool": "|b1",
    "int8": "|i1",
    "int16": "<i2",
    "int32": "<i4",
    "int64": "<i8",
    "uint8": "|u1",
    "uint16": "<u2",
    "uint32": "<u4",
    "uint64": "<u8",
    "float16": "<f2",
    "float32": "<f4",
    "float64": "<f8",
}
_V3_NAME_BY_V2: Final[Mapping[str, str]] = {code: name for name, code in _V3_NUMERIC.items()}
_V3_TIME: Final[Mapping[str, str]] = {"numpy.datetime64": "M", "numpy.timedelta64": "m"}
_V3_TIME_BY_KIND: Final[Mapping[str, str]] = {kind: name for name, kind in _V3_TIME.items()}
_TIME_UNITS: Final = frozenset(
    {"Y", "M", "W", "D", "h", "m", "s", "ms", "us", "μs", "ns", "ps", "fs", "as"}
)
_V2_DTYPE: Final = re.compile(r"[<>|](?:b1|[iu][1248]|f[248]|[mM]8\[\d*[A-Za-zμ]+\])")
_HEX_FILL: Final = re.compile(r"0x[0-9A-Fa-f]+")

_BLOSC_CNAMES: Final = frozenset({"lz4", "lz4hc", "blosclz", "snappy", "zlib", "zstd"})
_BLOSC_SHUFFLE_NAMES: Final[Mapping[int, str]] = {0: "noshuffle", 1: "shuffle", 2: "bitshuffle"}
_BLOSC_SHUFFLE_CODES: Final[Mapping[str, int]] = {
    name: code for code, name in _BLOSC_SHUFFLE_NAMES.items()
}
_BLOSC_AUTOSHUFFLE: Final = -1
_V2_CHECKSUM: Final[Mapping[str, Any]] = {"id": "crc32c", "location": "end"}


class _Unrepresentable(ValueError):
    """The value has no form in the target format; the text says why."""


def _dump(content: Mapping[str, Any]) -> bytes:
    return json.dumps(content, indent=2, ensure_ascii=False, allow_nan=True).encode("utf-8")


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _doc(view: NodeView, key: str) -> Any:
    return view.document.get(key, ABSENT)


def _attributes(view: NodeView) -> dict[str, Any]:
    """A copy of the node's attributes; ``{}`` when it stores none or they are not an object."""
    attributes = view.attributes
    return dict(attributes) if isinstance(attributes, dict) else {}


def _int_list(value: Any, *, minimum: int) -> list[int] | None:
    if not isinstance(value, list) or not all(_is_int(item) for item in value):
        return None
    return value if all(item >= minimum for item in value) else None


# --- data types --------------------------------------------------------------


def _admitted(dtype: np.dtype[Any]) -> bool:
    if dtype.kind in "mM":
        unit, count = np.datetime_data(dtype)
        return unit in _TIME_UNITS and 1 <= count < 2**31
    return dtype.kind in "biuf"


def _v2_dtype(view: NodeView) -> np.dtype[Any] | None:
    """The v2 dtype, byte order included, or ``None`` when the crosswalk does not admit it."""
    code = _doc(view, "dtype")
    if not isinstance(code, str) or not _V2_DTYPE.fullmatch(code):
        return None
    try:
        dtype = np.dtype(code)
    except TypeError:
        return None
    return dtype if _admitted(dtype) else None


def _v3_dtype(view: NodeView) -> np.dtype[Any] | None:
    """The v3 data type as a little-endian dtype, or ``None`` when it is not admitted."""
    data_type = _doc(view, "data_type")
    if isinstance(data_type, str):
        code = _V3_NUMERIC.get(data_type)
        return None if code is None else np.dtype(code)
    if not isinstance(data_type, dict) or set(data_type) != {"name", "configuration"}:
        return None
    name, configuration = data_type["name"], data_type["configuration"]
    if not isinstance(name, str) or name not in _V3_TIME or not isinstance(configuration, dict):
        return None
    if set(configuration) != {"unit", "scale_factor"}:
        return None
    unit, count = configuration["unit"], configuration["scale_factor"]
    if not isinstance(unit, str) or unit not in _TIME_UNITS:
        return None
    if not _is_int(count) or not 1 <= count < 2**31:
        return None
    return np.dtype(f"<{_V3_TIME[name]}8[{count}{unit}]")


def _v3_data_type(dtype: np.dtype[Any]) -> Any:
    if dtype.kind in "mM":
        unit, count = np.datetime_data(dtype)
        return {
            "name": _V3_TIME_BY_KIND[dtype.kind],
            "configuration": {"unit": unit, "scale_factor": count},
        }
    return _V3_NAME_BY_V2[dtype.newbyteorder("<").str]


def _v2_dtype_code(dtype: np.dtype[Any]) -> str:
    return dtype.newbyteorder("<").str


def _dtype_text(view: NodeView) -> str:
    key = "dtype" if view.zarr_format == 2 else "data_type"
    return json.dumps(_doc(view, key), ensure_ascii=False)


# --- fill values -------------------------------------------------------------


def _hex_float(dtype: np.dtype[Any], text: str) -> float:
    """Decode a v3 hex float fill, big-endian bytes as the v3 specification spells them."""
    digits = text[2:]
    if len(digits) != 2 * dtype.itemsize:
        raise _Unrepresentable(f"{text!r} is not {dtype.itemsize} bytes")
    code = {2: ">e", 4: ">f", 8: ">d"}[dtype.itemsize]
    return float(struct.unpack(code, bytes.fromhex(digits))[0])


def _canonical_fill(dtype: np.dtype[Any], value: Any) -> Any:
    """Return the fill as both formats spell it for *dtype*, or raise `_Unrepresentable`.

    A float keeps its JSON number, so a signed zero keeps its sign; a NaN or an
    infinity becomes its string token. A ``"NaT"`` becomes the int64 minimum.
    """
    if dtype.kind == "b":
        if isinstance(value, bool):
            return value
        raise _Unrepresentable("a bool array takes true or false")
    if dtype.kind in "iu":
        info = np.iinfo(dtype)
        if _is_int(value) and info.min <= value <= info.max:
            return value
        raise _Unrepresentable(
            f"an {dtype.name} array takes an integer in [{info.min}, {info.max}]"
        )
    if dtype.kind == "f":
        if isinstance(value, str) and value in _NAN_TOKENS:
            return value
        if not _is_number(value):
            raise _Unrepresentable(f"a {dtype.name} array takes a number, NaN or an infinity")
        if isinstance(value, float) and math.isnan(value):
            return "NaN"
        if isinstance(value, float) and math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        try:
            with np.errstate(over="ignore"):
                cast = np.asarray(value, dtype=dtype)
        except OverflowError:
            cast = np.asarray(np.inf, dtype=dtype)
        if not np.isfinite(cast):
            raise _Unrepresentable(f"{value!r} overflows {dtype.name}")
        return value
    # datetime64 and timedelta64 store an int64 count.
    if value == "NaT":
        return _INT64_MIN
    if _is_int(value) and _INT64_MIN <= value < 2**63:
        return value
    raise _Unrepresentable(f"a {dtype.name} array takes an int64 count or NaT")


def _null_fill(dtype: np.dtype[Any]) -> Any:
    """The fill zarr-python 3 reads for a v2 null fill: zero, false, or NaT for time."""
    if dtype.kind == "b":
        return False
    if dtype.kind in "iu":
        return 0
    if dtype.kind == "f":
        return 0.0
    return _INT64_MIN


def _is_time_nat(view: NodeView, dtype: np.dtype[Any]) -> bool:
    """Whether an int64 array holds CF-encoded time with a NaT fill."""
    units = _attributes(view).get("units")
    value = _doc(view, "fill_value")
    return (
        dtype == np.dtype("<i8")
        and _is_int(value)
        and value == _INT64_MIN
        and isinstance(units, str)
        and "since" in units
    )


# --- codecs ------------------------------------------------------------------


def _bytes_codec(dtype: np.dtype[Any]) -> dict[str, Any]:
    if dtype.itemsize == 1:
        return {"name": "bytes"}
    endian = "big" if dtype.str[0] == ">" else "little"
    return {"name": "bytes", "configuration": {"endian": endian}}


def _v2_codec_to_v3(config: Any, *, typesize: int) -> dict[str, Any]:
    """Map one v2 numcodecs config to its v3 codec, or raise `_Unrepresentable`."""
    if not isinstance(config, dict) or not isinstance(config.get("id"), str):
        raise _Unrepresentable(f"{config!r} is not a codec configuration")
    codec_id = config["id"]
    keys = set(config) - {"id"}
    if codec_id == "zstd" and {"level"} <= keys <= {"level", "checksum"}:
        # The numcodecs default for an absent checksum key is False.
        level, checksum = config["level"], config.get("checksum", False)
        if _is_int(level) and isinstance(checksum, bool):
            return {"name": "zstd", "configuration": {"level": level, "checksum": checksum}}
    if codec_id == "blosc" and {"cname", "clevel", "shuffle", "blocksize"} <= keys:
        return _v2_blosc_to_v3(config, keys=keys, typesize=typesize)
    if codec_id == "crc32c" and keys <= {"location"} and config.get("location", "end") == "end":
        return {"name": "crc32c"}
    raise _Unrepresentable(
        f"codec {json.dumps(config)} is not zstd, blosc, or crc32c with its checksum at the end"
    )


def _v2_blosc_to_v3(config: Mapping[str, Any], *, keys: set[str], typesize: int) -> dict[str, Any]:
    if not keys <= {"cname", "clevel", "shuffle", "blocksize", "typesize"}:
        raise _Unrepresentable(f"blosc keys {sorted(keys)} are not all known")
    cname, clevel, shuffle, blocksize = (
        config["cname"],
        config["clevel"],
        config["shuffle"],
        config["blocksize"],
    )
    stored_typesize = config.get("typesize", typesize)
    if (
        not isinstance(cname, str)
        or cname not in _BLOSC_CNAMES
        or not (_is_int(clevel) and 0 <= clevel <= 9)
        or not (_is_int(blocksize) and blocksize >= 0)
        or not (_is_int(stored_typesize) and stored_typesize >= 1)
        or not (_is_int(shuffle) and (shuffle in _BLOSC_SHUFFLE_NAMES or shuffle == -1))
    ):
        raise _Unrepresentable(f"blosc configuration {json.dumps(config)} is not valid")
    if shuffle == _BLOSC_AUTOSHUFFLE:
        # numcodecs resolves AUTOSHUFFLE per buffer: bit shuffle for 1-byte items, else byte shuffle.
        shuffle = 2 if typesize == 1 else 1
    return {
        "name": "blosc",
        "configuration": {
            "typesize": stored_typesize,
            "cname": cname,
            "clevel": clevel,
            "shuffle": _BLOSC_SHUFFLE_NAMES[shuffle],
            "blocksize": blocksize,
        },
    }


def _v2_codecs(view: NodeView, dtype: np.dtype[Any] | None) -> list[dict[str, Any]]:
    """The v3 codec chain of a v2 array, or raise `_Unrepresentable`."""
    filters = _doc(view, "filters")
    compressor = _doc(view, "compressor")
    if filters is not None and not isinstance(filters, list):
        raise _Unrepresentable(f"filters {filters!r} is not a list")
    itemsize = 1 if dtype is None else dtype.itemsize
    chain: list[dict[str, Any]] = []
    for config in filters or []:
        if not isinstance(config, dict) or config.get("id") != "crc32c":
            raise _Unrepresentable(f"filter {json.dumps(config)} is not crc32c")
        chain.append(_v2_codec_to_v3(config, typesize=itemsize))
    if compressor is not None:
        # A checksum filter hands the compressor a byte buffer, so its item size is 1.
        typesize = 1 if chain else itemsize
        chain.append(_v2_codec_to_v3(compressor, typesize=typesize))
    head = [_bytes_codec(dtype)] if dtype is not None else []
    return head + chain


def _v3_codec_list(view: NodeView) -> list[dict[str, Any]] | None:
    codecs = _doc(view, "codecs")
    if not isinstance(codecs, list) or not all(isinstance(codec, dict) for codec in codecs):
        return None
    return codecs


def _has_shards(view: NodeView) -> bool:
    return any(codec.get("name") == "sharding_indexed" for codec in _v3_codec_list(view) or [])


def _is_big_endian(view: NodeView) -> bool:
    dtype = _v3_dtype(view)
    codecs = _v3_codec_list(view)
    if dtype is None or dtype.itemsize == 1 or not codecs:
        return False
    head = codecs[0]
    configuration = head.get("configuration")
    return (
        head.get("name") == "bytes"
        and isinstance(configuration, dict)
        and configuration.get("endian") == "big"
    )


def _v3_compressor_to_v2(codec: Mapping[str, Any]) -> dict[str, Any]:
    """Map one v3 bytes-to-bytes codec to its v2 numcodecs config, or raise `_Unrepresentable`."""
    name = codec.get("name")
    configuration = codec.get("configuration", {})
    if not isinstance(configuration, dict):
        raise _Unrepresentable(f"codec {json.dumps(codec)} has no configuration object")
    keys = set(codec) - {"name", "configuration"}
    if keys:
        raise _Unrepresentable(f"codec {json.dumps(codec)} holds unknown keys")
    if name == "zstd" and {"level"} <= set(configuration) <= {"level", "checksum"}:
        level, checksum = configuration["level"], configuration.get("checksum", False)
        if _is_int(level) and isinstance(checksum, bool):
            return {"id": "zstd", "level": level, "checksum": checksum}
    if name == "blosc":
        return _v3_blosc_to_v2(configuration)
    if name == "crc32c" and not configuration:
        return dict(_V2_CHECKSUM)
    raise _Unrepresentable(f"codec {json.dumps(codec)} is not a valid zstd, blosc or crc32c codec")


def _v3_blosc_to_v2(configuration: Mapping[str, Any]) -> dict[str, Any]:
    required = {"cname", "clevel", "shuffle", "blocksize"}
    if not required <= set(configuration) <= {*required, "typesize"}:
        raise _Unrepresentable(f"blosc configuration {json.dumps(configuration)} is not valid")
    cname, clevel, shuffle, blocksize = (
        configuration["cname"],
        configuration["clevel"],
        configuration["shuffle"],
        configuration["blocksize"],
    )
    typesize = configuration.get("typesize", 1)
    if (
        not isinstance(cname, str)
        or cname not in _BLOSC_CNAMES
        or not (_is_int(clevel) and 0 <= clevel <= 9)
        or not (_is_int(blocksize) and blocksize >= 0)
        or not (_is_int(typesize) and typesize >= 1)
        or not isinstance(shuffle, str)
        or shuffle not in _BLOSC_SHUFFLE_CODES
    ):
        raise _Unrepresentable(f"blosc configuration {json.dumps(configuration)} is not valid")
    # numcodecs before 0.16 takes no typesize, so the v2 config leaves it out;
    # blosc reads the item size of stored chunks from each chunk's header.
    return {
        "id": "blosc",
        "cname": cname,
        "clevel": clevel,
        "shuffle": _BLOSC_SHUFFLE_CODES[shuffle],
        "blocksize": blocksize,
    }


def _v3_codecs(view: NodeView) -> tuple[Any, Any]:
    """The v2 ``(filters, compressor)`` of a v3 array, or raise `_Unrepresentable`.

    The chain must be ``bytes``, then any crc32c codecs, then at most one more
    codec. The crc32c codecs before the last become v2 filters.
    """
    codecs = _v3_codec_list(view)
    dtype = _v3_dtype(view)
    if not codecs or dtype is None:
        raise _Unrepresentable("the codec list is empty or not a list of objects")
    head, rest = codecs[0], codecs[1:]
    configuration = head.get("configuration", {})
    endian = configuration.get("endian") if isinstance(configuration, dict) else ABSENT
    if (
        head.get("name") != "bytes"
        or set(head) - {"name", "configuration"}
        or not isinstance(configuration, dict)
        or set(configuration) - {"endian"}
        or (dtype.itemsize > 1 and endian != "little")
        or endian not in (None, "little", "big")
    ):
        raise _Unrepresentable(f"the first codec {json.dumps(head)} is not a bytes codec")
    if not rest:
        return None, None
    filters: list[dict[str, Any]] = []
    for codec in rest[:-1]:
        config = _v3_compressor_to_v2(codec)
        if config["id"] != "crc32c":
            raise _Unrepresentable(
                f"codec {json.dumps(codec)} precedes another; a v2 array places it last"
            )
        filters.append(config)
    return (filters or None), _v3_compressor_to_v2(rest[-1])


# --- refusal checks ----------------------------------------------------------


def _missing(view: NodeView, required: tuple[str, ...]) -> str | None:
    if view.node_type != "array":
        return None
    absent = [key for key in required if key not in view.document]
    return f"keys {', '.join(absent)} are missing" if absent else None


def _unknown_keys(view: NodeView, known: frozenset[str]) -> str | None:
    extra = [
        key
        for key in view.document
        if key not in known and not (view.node_type == "group" and key == _CONSOLIDATED_KEY)
    ]
    return f"keys {', '.join(extra)} are outside the specification" if extra else None


def _check_v2_extension(view: NodeView) -> str | None:
    known = _V2_ARRAY_KEYS if view.node_type == "array" else _V2_GROUP_KEYS
    extra = [key for key in view.document if key not in known]
    return f"keys {', '.join(extra)} are outside the v2 specification" if extra else None


def _check_attributes_object(view: NodeView) -> str | None:
    if view.attributes is ABSENT or isinstance(view.attributes, dict):
        return None
    return "its attributes are not a JSON object"


def _check_v2_grid(view: NodeView) -> str | None:
    shape = _int_list(_doc(view, "shape"), minimum=0)
    chunks = _int_list(_doc(view, "chunks"), minimum=1)
    if shape is None or chunks is None or len(shape) != len(chunks):
        return "shape and chunks are not equal-length lists of sizes"
    return None


def _check_v2_separator(view: NodeView) -> str | None:
    separator = view.document.get("dimension_separator", ".")
    return None if separator in (".", "/") else f"dimension_separator {separator!r} is not . or /"


def _check_v2_order(view: NodeView) -> str | None:
    order = _doc(view, "order")
    return None if order == "C" else f"order {order!r} needs a transpose codec; only C crosses"


def _check_v2_data_type(view: NodeView) -> str | None:
    if _v2_dtype(view) is not None:
        return None
    return f"dtype {_dtype_text(view)} is outside bool, integers, float16/32/64 and datetime64/timedelta64"


def _check_v2_codecs(view: NodeView) -> str | None:
    try:
        _v2_codecs(view, _v2_dtype(view))
    except _Unrepresentable as exc:
        return str(exc)
    return None


def _check_v2_fill(view: NodeView) -> str | None:
    dtype = _v2_dtype(view)
    value = _doc(view, "fill_value")
    if dtype is None or value is None or value is ABSENT:
        return None
    try:
        _canonical_fill(dtype, value)
    except _Unrepresentable as exc:
        return f"fill_value {json.dumps(value)} is not valid: {exc}"
    return None


def _dimension_problem(names: Any, shape: Any, label: str) -> str | None:
    ndim = len(shape) if isinstance(shape, list) else None
    if (
        not isinstance(names, list)
        or not all(isinstance(name, str) for name in names)
        or (ndim is not None and len(names) != ndim)
    ):
        return f"{label} {json.dumps(names)} is not a list of {ndim} names"
    return None


def _check_v2_dimensions(view: NodeView) -> str | None:
    if view.dimension_names is ABSENT:
        return None
    return _dimension_problem(view.dimension_names, _doc(view, "shape"), _V2_DIMENSIONS_ATTR)


def _check_v3_grid(view: NodeView) -> str | None:
    grid = _doc(view, "chunk_grid")
    shape = _int_list(_doc(view, "shape"), minimum=0)
    configuration = grid.get("configuration") if isinstance(grid, dict) else None
    chunks = (
        _int_list(configuration.get("chunk_shape"), minimum=1)
        if isinstance(configuration, dict)
        else None
    )
    if (
        not isinstance(grid, dict)
        or grid.get("name") != "regular"
        or set(grid) != {"name", "configuration"}
        or not isinstance(configuration, dict)
        or set(configuration) != {"chunk_shape"}
        or shape is None
        or chunks is None
        or len(shape) != len(chunks)
    ):
        return f"chunk_grid {json.dumps(grid)} is not a regular grid that fits shape"
    return None


def _v3_separator(view: NodeView) -> str | None:
    encoding = _doc(view, "chunk_key_encoding")
    if not isinstance(encoding, dict) or encoding.get("name") != "v2":
        return None
    if set(encoding) - {"name", "configuration"}:
        return None
    configuration = encoding.get("configuration", {})
    if not isinstance(configuration, dict) or set(configuration) - {"separator"}:
        return None
    separator = configuration.get("separator", ".")
    return separator if separator in (".", "/") else None


def _check_v3_key_encoding(view: NodeView) -> str | None:
    if _v3_separator(view) is not None:
        return None
    encoding = json.dumps(_doc(view, "chunk_key_encoding"))
    return f"chunk_key_encoding {encoding} is not v2 with separator . or /"


def _check_v3_storage_transformers(view: NodeView) -> str | None:
    transformers = view.document.get("storage_transformers", [])
    return None if transformers == [] else f"storage_transformers {json.dumps(transformers)}"


def _check_v3_data_type(view: NodeView) -> str | None:
    if _v3_dtype(view) is not None:
        return None
    return f"data_type {_dtype_text(view)} is outside bool, integers, float16/32/64 and numpy.datetime64/timedelta64"


def _check_v3_shards(view: NodeView) -> str | None:
    return "it is sharded (codec sharding_indexed)" if _has_shards(view) else None


def _check_v3_big_endian(view: NodeView) -> str | None:
    return "its bytes codec is big-endian" if _is_big_endian(view) else None


def _check_v3_codecs(view: NodeView) -> str | None:
    if _v3_dtype(view) is None or _has_shards(view) or _is_big_endian(view):
        return None
    try:
        _v3_codecs(view)
    except _Unrepresentable as exc:
        return str(exc)
    return None


def _v3_hex_fill(view: NodeView) -> tuple[np.dtype[Any], str] | None:
    """The float dtype and hex fill of an array whose v3 fill is a hex string."""
    dtype = _v3_dtype(view)
    value = _doc(view, "fill_value")
    if dtype is None or dtype.kind != "f" or not isinstance(value, str):
        return None
    return (dtype, value) if _HEX_FILL.fullmatch(value) else None


def _hex_is_nan(dtype: np.dtype[Any], text: str) -> bool:
    try:
        return math.isnan(_hex_float(dtype, text))
    except _Unrepresentable:
        return False


def _check_v3_nan_payload(view: NodeView) -> str | None:
    found = _v3_hex_fill(view)
    if found is None or not _hex_is_nan(*found):
        return None
    return f"fill_value {found[1]!r} is a hex NaN; a v2 fill holds only the NaN token, without a payload"


def _check_v3_hex(view: NodeView) -> str | None:
    found = _v3_hex_fill(view)
    if found is None or _hex_is_nan(*found):
        return None
    return f"fill_value {found[1]!r} is hex-encoded; a v2 reader refuses a hex fill"


def _check_v3_fill(view: NodeView) -> str | None:
    dtype = _v3_dtype(view)
    value = _doc(view, "fill_value")
    if dtype is None or value is ABSENT or _v3_hex_fill(view) is not None:
        return None
    try:
        _canonical_fill(dtype, value)
    except _Unrepresentable as exc:
        return f"fill_value {json.dumps(value)} is not valid: {exc}"
    return None


def _check_v3_dimensions(view: NodeView) -> str | None:
    if view.dimension_names is ABSENT or view.dimension_names is None:
        return None
    return _dimension_problem(view.dimension_names, _doc(view, "shape"), "dimension_names")


def _check_v3_reserved_attribute(view: NodeView) -> str | None:
    if view.node_type == "array" and _V2_DIMENSIONS_ATTR in _attributes(view):
        return f"its attributes hold {_V2_DIMENSIONS_ATTR}, which the v2 view writes from dimension_names"
    return None


# --- projections -------------------------------------------------------------


def _v2_array_fill(view: NodeView) -> Mapping[str, Any] | None:
    value = _doc(view, "fill_value")
    if value is None:
        return None
    dtype = _require(_v2_dtype(view))
    return {"zarr.json:fill_value": _canonical_fill(dtype, value)}


def _v2_null_fill(view: NodeView) -> Mapping[str, Any] | None:
    if _doc(view, "fill_value") is not None:
        return None
    return {"zarr.json:fill_value": _null_fill(_require(_v2_dtype(view)))}


def _v2_attributes(view: NodeView) -> Mapping[str, Any]:
    attributes = _attributes(view)
    if view.node_type == "array":
        attributes.pop(_V2_DIMENSIONS_ATTR, None)
    return {"zarr.json:attributes": attributes}


def _v2_dimension_names(view: NodeView) -> Mapping[str, Any] | None:
    names = view.dimension_names
    return None if names is ABSENT else {"zarr.json:dimension_names": list(names)}


def _v3_fill_kind(view: NodeView) -> str:
    """Which v2 fill row applies: ``integer_null``, ``time_nat`` or ``preserve``."""
    dtype = _require(_v3_dtype(view))
    if dtype.kind not in "iu":
        return "preserve"
    return "time_nat" if _is_time_nat(view, dtype) else "integer_null"


def _v3_fill(view: NodeView) -> Mapping[str, Any] | None:
    if _v3_fill_kind(view) != "preserve":
        return None
    dtype = _require(_v3_dtype(view))
    return {".zarray:fill_value": _canonical_fill(dtype, _doc(view, "fill_value"))}


def _v3_integer_null(view: NodeView) -> Mapping[str, Any] | None:
    return {".zarray:fill_value": None} if _v3_fill_kind(view) == "integer_null" else None


def _v3_time_nat(view: NodeView) -> Mapping[str, Any] | None:
    return {".zarray:fill_value": _INT64_MIN} if _v3_fill_kind(view) == "time_nat" else None


def _v3_codec_fields(view: NodeView) -> Mapping[str, Any]:
    filters, compressor = _v3_codecs(view)
    return {".zarray:filters": filters, ".zarray:compressor": compressor}


def _v3_attributes(view: NodeView) -> Mapping[str, Any]:
    return {".zattrs": _attributes(view)}


def _v3_array_dimensions(view: NodeView) -> Mapping[str, Any] | None:
    names = view.dimension_names
    if names is ABSENT or names is None:
        return None
    return {f".zattrs:{_V2_DIMENSIONS_ATTR}": list(names)}


def _v3_chunks(view: NodeView) -> Mapping[str, Any]:
    return {".zarray:chunks": list(_doc(view, "chunk_grid")["configuration"]["chunk_shape"])}


def _require(dtype: np.dtype[Any] | None) -> np.dtype[Any]:
    if dtype is None:
        raise RuntimeError("a projection ran on a data type its refusal row admits")
    return dtype


# --- the table ---------------------------------------------------------------

_ARRAY: Final = ("array",)
_GROUP: Final = ("group",)
_BOTH: Final = ("array", "group")
_V2V3: Final = CrosswalkDirection.V2_TO_V3
_V3V2: Final = CrosswalkDirection.V3_TO_V2
_P: Final = RowAction.PRESERVE
_J: Final = RowAction.PROJECT
_R: Final = RowAction.REFUSE


def _refusal(
    name: str,
    direction: CrosswalkDirection,
    node_types: tuple[str, ...],
    rule: str,
    check: Callable[[NodeView], str | None],
) -> CrosswalkRow:
    return CrosswalkRow(
        id=f"{direction}.refuse.{name}",
        direction=direction,
        action=_R,
        node_types=node_types,
        fields=(),
        rule=rule,
        refuse=check,
    )


def _row(
    name: str,
    direction: CrosswalkDirection,
    action: RowAction,
    node_types: tuple[str, ...],
    fields: tuple[str, ...],
    rule: str,
    project: Callable[[NodeView], Mapping[str, Any] | None],
) -> CrosswalkRow:
    return CrosswalkRow(
        id=f"{direction}.{name}",
        direction=direction,
        action=action,
        node_types=node_types,
        fields=fields,
        rule=rule,
        project=project,
    )


def _constant(fields: Mapping[str, Any]) -> Callable[[NodeView], Mapping[str, Any]]:
    return lambda _view: fields


CROSSWALK_ROWS: Final[tuple[CrosswalkRow, ...]] = (
    # v2 to v3: refusals, checked before any projection.
    _refusal(
        "missing_keys",
        _V2V3,
        _ARRAY,
        "A .zarray lacking a key that the v2 specification requires refuses.",
        lambda view: _missing(view, _V2_ARRAY_REQUIRED),
    ),
    _refusal(
        "unknown_keys",
        _V2V3,
        _BOTH,
        "A .zarray or .zgroup key outside the v2 specification refuses; v3 readers would have to understand it.",
        _check_v2_extension,
    ),
    _refusal(
        "attributes_not_object",
        _V2V3,
        _BOTH,
        "A .zattrs that is not a JSON object refuses.",
        _check_attributes_object,
    ),
    _refusal(
        "chunk_grid",
        _V2V3,
        _ARRAY,
        "Shape and chunks that are not equal-length lists of sizes, chunks at least 1, refuse.",
        _check_v2_grid,
    ),
    _refusal(
        "dimension_separator",
        _V2V3,
        _ARRAY,
        "A dimension_separator other than . or / refuses.",
        _check_v2_separator,
    ),
    _refusal(
        "order",
        _V2V3,
        _ARRAY,
        "An order other than C refuses; the transpose codec is outside the admitted codecs.",
        _check_v2_order,
    ),
    _refusal(
        "data_type",
        _V2V3,
        _ARRAY,
        "A dtype outside bool, integers, float16/32/64 and datetime64/timedelta64 with a unit refuses.",
        _check_v2_data_type,
    ),
    _refusal(
        "codecs",
        _V2V3,
        _ARRAY,
        "A compressor outside zstd, blosc and crc32c, or a filter other than crc32c, refuses.",
        _check_v2_codecs,
    ),
    _refusal(
        "fill_value",
        _V2V3,
        _ARRAY,
        "A non-null fill_value that is not a valid value of the dtype refuses.",
        _check_v2_fill,
    ),
    _refusal(
        "dimension_names",
        _V2V3,
        _ARRAY,
        "An _ARRAY_DIMENSIONS that is not a list of one name per axis refuses.",
        _check_v2_dimensions,
    ),
    # v2 to v3: fields.
    _row(
        "zarr_format",
        _V2V3,
        _J,
        _BOTH,
        ("zarr.json:zarr_format",),
        "zarr_format becomes 3.",
        _constant({"zarr.json:zarr_format": 3}),
    ),
    _row(
        "node_type",
        _V2V3,
        _J,
        _BOTH,
        ("zarr.json:node_type",),
        "node_type is the v2 document kind: array for .zarray, group for .zgroup.",
        lambda view: {"zarr.json:node_type": view.node_type},
    ),
    _row(
        "shape",
        _V2V3,
        _P,
        _ARRAY,
        ("zarr.json:shape",),
        "shape is kept.",
        lambda view: {"zarr.json:shape": list(_doc(view, "shape"))},
    ),
    _row(
        "chunk_grid",
        _V2V3,
        _J,
        _ARRAY,
        ("zarr.json:chunk_grid",),
        "chunks becomes the chunk_shape of a regular chunk_grid.",
        lambda view: {
            "zarr.json:chunk_grid": {
                "name": "regular",
                "configuration": {"chunk_shape": list(_doc(view, "chunks"))},
            }
        },
    ),
    _row(
        "chunk_key_encoding",
        _V2V3,
        _J,
        _ARRAY,
        ("zarr.json:chunk_key_encoding",),
        "dimension_separator, . when absent, becomes the separator of a v2 chunk_key_encoding, so chunk keys stay.",
        lambda view: {
            "zarr.json:chunk_key_encoding": {
                "name": "v2",
                "configuration": {"separator": view.document.get("dimension_separator", ".")},
            }
        },
    ),
    _row(
        "data_type",
        _V2V3,
        _J,
        _ARRAY,
        ("zarr.json:data_type",),
        "dtype becomes its v3 data_type name; the byte order moves to the bytes codec.",
        lambda view: {"zarr.json:data_type": _v3_data_type(_require(_v2_dtype(view)))},
    ),
    _row(
        "codecs",
        _V2V3,
        _J,
        _ARRAY,
        ("zarr.json:codecs",),
        "codecs are bytes with the dtype's byte order, then each crc32c filter, then the "
        "compressor; a blosc typesize is the item size it encoded and AUTOSHUFFLE resolves as numcodecs does.",
        lambda view: {"zarr.json:codecs": _v2_codecs(view, _require(_v2_dtype(view)))},
    ),
    _row(
        "fill_value",
        _V2V3,
        _P,
        _ARRAY,
        ("zarr.json:fill_value",),
        "A non-null fill_value is kept; a bare NaN or infinity becomes its string token and NaT the int64 minimum.",
        _v2_array_fill,
    ),
    _row(
        "fill_value_null",
        _V2V3,
        _J,
        _ARRAY,
        ("zarr.json:fill_value",),
        "A null fill_value becomes what zarr-python 3 reads for it: false, 0, 0.0 or NaT; every chunk must be stored.",
        _v2_null_fill,
    ),
    _row(
        "attributes",
        _V2V3,
        _P,
        _BOTH,
        ("zarr.json:attributes",),
        "The .zattrs content is kept as attributes, without an array's _ARRAY_DIMENSIONS; no .zattrs gives {}.",
        _v2_attributes,
    ),
    _row(
        "dimension_names",
        _V2V3,
        _J,
        _ARRAY,
        ("zarr.json:dimension_names",),
        "_ARRAY_DIMENSIONS becomes dimension_names; without it the array has none.",
        _v2_dimension_names,
    ),
    _row(
        "storage_transformers",
        _V2V3,
        _J,
        _ARRAY,
        ("zarr.json:storage_transformers",),
        "storage_transformers is the empty list.",
        _constant({"zarr.json:storage_transformers": []}),
    ),
    _row(
        "consolidated_metadata",
        _V2V3,
        _J,
        _GROUP,
        (),
        "A group's consolidated image is not crossed; build_consolidated_image rebuilds it from the node documents.",
        _constant({}),
    ),
    # v3 to v2: refusals, checked before any projection.
    _refusal(
        "missing_keys",
        _V3V2,
        _ARRAY,
        "A zarr.json lacking a key that the v3 specification requires refuses.",
        lambda view: _missing(view, _V3_ARRAY_REQUIRED),
    ),
    _refusal(
        "unknown_keys",
        _V3V2,
        _BOTH,
        "A key outside the v3 core keys refuses, must_understand false included; a group's consolidated_metadata is exempt.",
        lambda view: _unknown_keys(
            view, _V3_ARRAY_KEYS if view.node_type == "array" else _V3_GROUP_KEYS
        ),
    ),
    _refusal(
        "attributes_not_object",
        _V3V2,
        _BOTH,
        "Attributes that are not a JSON object refuse.",
        _check_attributes_object,
    ),
    _refusal(
        "chunk_grid",
        _V3V2,
        _ARRAY,
        "A chunk_grid that is not regular, or whose chunk_shape does not fit shape, refuses.",
        _check_v3_grid,
    ),
    _refusal(
        "chunk_key_encoding",
        _V3V2,
        _ARRAY,
        "A chunk_key_encoding other than v2 with separator . or / refuses; v2 readers cannot find c/ keys.",
        _check_v3_key_encoding,
    ),
    _refusal(
        "storage_transformers",
        _V3V2,
        _ARRAY,
        "A storage_transformers list that is not empty refuses.",
        _check_v3_storage_transformers,
    ),
    _refusal(
        "data_type",
        _V3V2,
        _ARRAY,
        "A data_type outside bool, integers, float16/32/64 and numpy.datetime64/timedelta64 refuses.",
        _check_v3_data_type,
    ),
    _refusal(
        "shards",
        _V3V2,
        _ARRAY,
        "A sharded array refuses; a v2 array has no shards.",
        _check_v3_shards,
    ),
    _refusal(
        "big_endian",
        _V3V2,
        _ARRAY,
        "A big-endian bytes codec on a multi-byte data type refuses.",
        _check_v3_big_endian,
    ),
    _refusal(
        "codecs",
        _V3V2,
        _ARRAY,
        "A codec chain other than bytes, any crc32c, then at most one zstd, blosc or crc32c refuses.",
        _check_v3_codecs,
    ),
    _refusal(
        "fill_nan_payload",
        _V3V2,
        _ARRAY,
        "A hex fill_value that is a NaN refuses, canonical or not; a v2 fill holds only the NaN token.",
        _check_v3_nan_payload,
    ),
    _refusal(
        "fill_hex",
        _V3V2,
        _ARRAY,
        "Any other hex fill_value refuses; a v2 reader refuses a hex fill.",
        _check_v3_hex,
    ),
    _refusal(
        "fill_value",
        _V3V2,
        _ARRAY,
        "A fill_value that is not a valid value of the data type refuses.",
        _check_v3_fill,
    ),
    _refusal(
        "dimension_names",
        _V3V2,
        _ARRAY,
        "dimension_names that are not one string per axis refuse; _ARRAY_DIMENSIONS holds no null.",
        _check_v3_dimensions,
    ),
    _refusal(
        "array_dimensions_attribute",
        _V3V2,
        _ARRAY,
        "An array attribute named _ARRAY_DIMENSIONS refuses; the v2 view writes it from dimension_names.",
        _check_v3_reserved_attribute,
    ),
    # v3 to v2: fields.
    _row(
        "zarr_format",
        _V3V2,
        _J,
        _ARRAY,
        (".zarray:zarr_format",),
        "zarr_format becomes 2.",
        _constant({".zarray:zarr_format": 2}),
    ),
    _row(
        "group",
        _V3V2,
        _J,
        _GROUP,
        (".zgroup:zarr_format",),
        "A group becomes a .zgroup holding zarr_format 2.",
        _constant({".zgroup:zarr_format": 2}),
    ),
    _row(
        "shape",
        _V3V2,
        _P,
        _ARRAY,
        (".zarray:shape",),
        "shape is kept.",
        lambda view: {".zarray:shape": list(_doc(view, "shape"))},
    ),
    _row(
        "chunks",
        _V3V2,
        _J,
        _ARRAY,
        (".zarray:chunks",),
        "The chunk_shape of the regular chunk_grid becomes chunks.",
        _v3_chunks,
    ),
    _row(
        "dtype",
        _V3V2,
        _J,
        _ARRAY,
        (".zarray:dtype",),
        "data_type becomes its little-endian v2 dtype string, | for one-byte types.",
        lambda view: {".zarray:dtype": _v2_dtype_code(_require(_v3_dtype(view)))},
    ),
    _row(
        "fill_value",
        _V3V2,
        _P,
        _ARRAY,
        (".zarray:fill_value",),
        "The fill_value of a bool, float or time array is kept; NaT becomes the int64 minimum.",
        _v3_fill,
    ),
    # Decision L1 (2026-11-08): integer arrays get a null v2 fill and every chunk stored.
    _row(
        "fill_value_integer_null",
        _V3V2,
        _J,
        _ARRAY,
        (".zarray:fill_value",),
        "An integer array's fill_value becomes null, so v2 readers mask no value; every chunk must be stored.",
        _v3_integer_null,
    ),
    # Decision L1 (2026-11-08): time-valued int64 arrays with a NaT fill keep it.
    _row(
        "fill_value_time_nat",
        _V3V2,
        _P,
        _ARRAY,
        (".zarray:fill_value",),
        "An int64 array whose units contain since and whose fill_value is the int64 minimum keeps that fill.",
        _v3_time_nat,
    ),
    _row(
        "order",
        _V3V2,
        _J,
        _ARRAY,
        (".zarray:order",),
        "order is C; the codec chain holds no transpose.",
        _constant({".zarray:order": "C"}),
    ),
    _row(
        "codecs",
        _V3V2,
        _J,
        _ARRAY,
        (".zarray:filters", ".zarray:compressor"),
        "The bytes codec is dropped, crc32c codecs before the last become filters, and the last "
        "codec becomes the compressor; none gives null.",
        _v3_codec_fields,
    ),
    _row(
        "dimension_separator",
        _V3V2,
        _J,
        _ARRAY,
        (".zarray:dimension_separator",),
        "The separator of the v2 chunk_key_encoding, . when absent, becomes dimension_separator.",
        lambda view: {".zarray:dimension_separator": _v3_separator(view)},
    ),
    _row(
        "attributes",
        _V3V2,
        _P,
        _BOTH,
        (".zattrs",),
        "attributes are kept in .zattrs; none gives {}.",
        _v3_attributes,
    ),
    _row(
        "array_dimensions",
        _V3V2,
        _J,
        _ARRAY,
        (f".zattrs:{_V2_DIMENSIONS_ATTR}",),
        "dimension_names become the _ARRAY_DIMENSIONS attribute; without them none is written.",
        _v3_array_dimensions,
    ),
    _row(
        "consolidated_metadata",
        _V3V2,
        _J,
        _GROUP,
        (),
        "A group's consolidated_metadata is dropped; build_consolidated_image builds the .zmetadata.",
        _constant({}),
    ),
)
"""Every row of the crosswalk, refusals of a direction before its fields."""

# The rows that write a v2 null fill or read one; their arrays need every chunk stored.
_EVERY_CHUNK_ROWS: Final = frozenset(
    {f"{_V2V3}.fill_value_null", f"{_V3V2}.fill_value_integer_null"}
)


def _rows_for(direction: CrosswalkDirection, node_type: str) -> list[CrosswalkRow]:
    return [
        row for row in CROSSWALK_ROWS if row.direction == direction and node_type in row.node_types
    ]


def _refusal_message(row: CrosswalkRow, view: NodeView, reason: str) -> Message:
    if view.node_type == "array":
        return Message(
            "Zarr array {array_path!r} cannot cross {direction}: {reason}.",
            array_path=view.path,
            direction=row.direction.value,
            reason=reason,
            row=row.id,
        )
    return Message(
        "Zarr group {group!r} cannot cross {direction}: {reason}.",
        group=view.path,
        direction=row.direction.value,
        reason=reason,
        row=row.id,
    )


def _cross(view: NodeView, direction: CrosswalkDirection) -> tuple[dict[str, Any], dict[str, str]]:
    """Run the rows of *direction* on *view*: refuse, or return each field and its row."""
    rows = _rows_for(direction, view.node_type)
    refusals: list[CrosswalkRefusal] = []
    for row in rows:
        if row.refuse is None:
            continue
        reason = row.refuse(view)
        if reason is not None:
            refusals.append(
                CrosswalkRefusal(row.id, view.path, _refusal_message(row, view, reason))
            )
    if refusals:
        raise CrosswalkRefusedError(refusals)

    values: dict[str, Any] = {}
    writers: dict[str, str] = {}
    for row in rows:
        if row.project is None:
            continue
        fragment = row.project(view)
        if fragment is None:
            continue
        for name, value in fragment.items():
            if name not in row.fields:
                raise RuntimeError(f"row {row.id} wrote {name}, which it does not declare")
            if name in writers:
                raise RuntimeError(f"rows {writers[name]} and {row.id} both write {name}")
            # A copy, so no caller edit reaches the source view or a row's constant.
            values[name] = copy.deepcopy(value)
            writers[name] = row.id
    return values, writers


def _documents(path: str, values: Mapping[str, Any], zarr_format: int) -> dict[str, dict[str, Any]]:
    """Assemble the fields into documents in zarr-python's key order."""

    def by_document(document: str) -> dict[str, Any]:
        prefix = f"{document}:"
        return {
            name[len(prefix) :]: value for name, value in values.items() if name.startswith(prefix)
        }

    def located(name: str) -> str:
        return f"{path}/{name}" if path else name

    if zarr_format == 3:
        content = by_document("zarr.json")
        order = _V3_ARRAY_ORDER if content.get("node_type") == "array" else _V3_GROUP_ORDER
        return {located("zarr.json"): {key: content[key] for key in order if key in content}}

    attributes = dict(values.get(".zattrs", {}))
    attributes.update(by_document(".zattrs"))
    documents: dict[str, dict[str, Any]] = {}
    if ".zgroup:zarr_format" in values:
        documents[located(".zgroup")] = by_document(".zgroup")
    else:
        content = by_document(".zarray")
        documents[located(".zarray")] = {
            key: content[key] for key in _V2_ARRAY_ORDER if key in content
        }
    documents[located(".zattrs")] = attributes
    return documents


def _result(view: NodeView, direction: CrosswalkDirection, zarr_format: int) -> CrosswalkResult:
    values, writers = _cross(view, direction)
    used = set(writers.values())
    rows = tuple(row.id for row in _rows_for(direction, view.node_type) if row.id in used)
    return CrosswalkResult(
        path=view.path,
        zarr_format=zarr_format,
        documents=_documents(view.path, values, zarr_format),
        rows=rows,
        requires_every_chunk=bool(used & _EVERY_CHUNK_ROWS),
    )


def to_v3(view: NodeView) -> CrosswalkResult:
    """Cross a v2 node into its v3 ``zarr.json``.

    Args:
        view: A v2 node, parsed with its ``.zattrs`` when the store holds one.

    Returns:
        The node's ``zarr.json`` content and the rows that wrote it.

    Raises:
        ValueError: *view* is not a v2 node.
        CrosswalkRefusedError: A refusal row applies; the error lists every one.
    """
    if view.zarr_format != 2:
        raise ValueError(f"node {view.path!r} is a v{view.zarr_format} node, not v2")
    return _result(view, _V2V3, 3)


def to_v2(view: NodeView) -> CrosswalkResult:
    """Project a v3 node into its v2 ``.zarray`` or ``.zgroup`` and ``.zattrs``.

    Args:
        view: A v3 node.

    Returns:
        The node's v2 documents and the rows that wrote them.

    Raises:
        ValueError: *view* is not a v3 node.
        CrosswalkRefusedError: A refusal row applies; the error lists every one.
    """
    if view.zarr_format != 3:
        raise ValueError(f"node {view.path!r} is a v{view.zarr_format} node, not v3")
    return _result(view, _V3V2, 2)


def _target_fields(target: NodeView) -> dict[str, Any]:
    """Flatten a node into crosswalk fields.

    Absent attributes count as ``{}``; attributes that are not an object stay as
    stored, so no row holds on them.
    """
    attributes: Any = {} if target.attributes is ABSENT else target.attributes
    if isinstance(attributes, dict):
        attributes = dict(attributes)
    if target.zarr_format == 3:
        fields = {
            f"zarr.json:{key}": value
            for key, value in target.document.items()
            if key != "attributes"
            and not (target.node_type == "group" and key == _CONSOLIDATED_KEY)
        }
        fields["zarr.json:attributes"] = attributes
        return fields
    document = ".zarray" if target.node_type == "array" else ".zgroup"
    fields = {f"{document}:{key}": value for key, value in target.document.items()}
    is_array = target.node_type == "array"
    if is_array and isinstance(attributes, dict) and _V2_DIMENSIONS_ATTR in attributes:
        fields[f".zattrs:{_V2_DIMENSIONS_ATTR}"] = attributes.pop(_V2_DIMENSIONS_ATTR)
    fields[".zattrs"] = attributes
    return fields


def _identical(left: Any, right: Any) -> bool:
    """JSON identity: types match and floats compare by bits, so -0.0 differs from 0.0."""
    if type(left) is not type(right):
        return False
    if isinstance(left, float):
        return struct.pack(">d", left) == struct.pack(">d", right)
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(_identical(left[k], right[k]) for k in left)
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _identical(a, b) for a, b in zip(left, right, strict=True)
        )
    return bool(left == right)


def check_rows(source: NodeView, target: NodeView) -> CrosswalkCheck:
    """Check a crossed node against every row that applies to its source.

    Each row recomputes its fields from *source*; the target must hold the same
    JSON values. A target field that no row writes is undeclared. Key order
    never counts.

    Args:
        source: The node as it was, v2 or v3.
        target: The same node in the other format.

    Returns:
        One verdict per field and the undeclared target fields.

    Raises:
        ValueError: The two views are in the same format or name different paths.
        CrosswalkRefusedError: *source* cannot cross at all.
    """
    if source.zarr_format == target.zarr_format:
        raise ValueError(f"both views of {source.path!r} are v{source.zarr_format}")
    if source.path != target.path:
        raise ValueError(f"source {source.path!r} and target {target.path!r} differ")
    direction = _V2V3 if source.zarr_format == 2 else _V3V2
    expected, writers = _cross(source, direction)
    found = _target_fields(target)
    checks = tuple(
        RowCheck(
            row=writers[name],
            field=name,
            expected=value,
            found=found.get(name, ABSENT),
            holds=name in found and _identical(value, found[name]),
        )
        for name, value in expected.items()
    )
    used = set(writers.values())
    return CrosswalkCheck(
        checks=checks,
        undeclared=tuple(sorted(found.keys() - expected.keys())),
        requires_every_chunk=bool(used & _EVERY_CHUNK_ROWS),
    )
