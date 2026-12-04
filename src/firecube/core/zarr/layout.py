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

"""Layout profiles, their resolution against a store, and the copy planner.

A `LayoutProfile` maps array-path or dimension-name patterns to an `ArrayLayout`.
`resolve_layout` applies a profile to the arrays of a store and returns integer
chunks, shards and codecs for every array, or refuses before any write.
`plan_rechunk` chooses how each array is copied within one memory budget, and
`worker_of` names the one worker that writes each target unit. The module reads
and writes no store.
"""

from __future__ import annotations

import hashlib
import itertools
import math
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum, StrEnum
from fnmatch import fnmatchcase
from types import MappingProxyType
from typing import Any, Final

import numpy as np
from zarr.codecs import BytesCodec
from zarr.dtype import parse_dtype
from zarr.registry import get_codec_class

from firecube.core.controlplane.types import canonical_json_bytes
from firecube.core.errors import ConfigurationError, Message, Param
from firecube.core.zarr.codec_pipeline import normalize_codec_dict
from firecube.core.zarr.crosswalk import CrosswalkRefusedError, to_v2
from firecube.core.zarr.metadata_documents import NodeView

__all__ = [
    "FULL_EXTENT",
    "SCRATCH_CODECS",
    "STORED",
    "ArrayDescription",
    "ArrayLayout",
    "ArrayPlan",
    "Buffer",
    "DtypeCodecs",
    "Hours",
    "KeyEncoding",
    "LayoutProfile",
    "LayoutRefusal",
    "LayoutRefusedError",
    "LayoutRule",
    "RechunkPlan",
    "ResolvedArrayLayout",
    "ResolvedLayout",
    "Size",
    "Stored",
    "Strategy",
    "UnitEncoding",
    "plan_array",
    "plan_rechunk",
    "region_units",
    "resolve_layout",
    "unit_count",
    "unit_encoding",
    "unit_grid",
    "unit_region",
    "worker_of",
    "worker_units",
]

FULL_EXTENT: Final = -1
"""A size that spans the whole extent of its dimension in the resolved shape."""


class Stored(Enum):
    """Marks a layout field that keeps the array's stored value."""

    STORED = "stored"


STORED: Final = Stored.STORED
"""Keep the array's stored chunks, shards or codecs."""

SCRATCH_CODECS: Final[tuple[Mapping[str, Any], ...]] = (
    MappingProxyType({"name": "bytes", "configuration": MappingProxyType({"endian": "little"})}),
)
"""The codec chain of a two-stage copy's scratch array, which is unsharded and uncompressed."""


@dataclass(frozen=True)
class Hours:
    """A size along a regular, described time axis, in hours.

    Resolution turns it into a step count. It refuses on any other axis, and
    where the hours are not a whole number of steps.

    Attributes:
        hours: A positive whole number of hours.

    Raises:
        TypeError: `hours` is not an integer.
        ValueError: `hours` is not positive.
    """

    hours: int

    def __post_init__(self) -> None:
        if not _is_int(self.hours):
            raise TypeError(f"Hours.hours must be an integer, got {self.hours!r}")
        if self.hours < 1:
            raise ValueError(f"Hours.hours must be positive, got {self.hours}")

    def to_json(self) -> dict[str, int]:
        """Return the recipe form, ``{"hours": n}``."""
        return {"hours": self.hours}


Size = int | Hours
"""A declared size: a positive step or cell count, `FULL_EXTENT`, or `Hours`."""


@dataclass(frozen=True)
class KeyEncoding:
    """A chunk key encoding.

    Attributes:
        name: ``"default"`` (keys under ``c/``) or ``"v2"`` (bare keys).
        separator: ``"/"`` or ``"."``.

    Raises:
        ValueError: The name or the separator is outside those values.
    """

    name: str = "default"
    separator: str = "/"

    def __post_init__(self) -> None:
        if self.name not in ("default", "v2"):
            raise ValueError(f"KeyEncoding.name must be 'default' or 'v2', got {self.name!r}")
        if self.separator not in ("/", "."):
            raise ValueError(f"KeyEncoding.separator must be '/' or '.', got {self.separator!r}")

    def to_json(self) -> dict[str, Any]:
        """Return the encoding as a v3 ``chunk_key_encoding`` object."""
        return {"name": self.name, "configuration": {"separator": self.separator}}


@dataclass(frozen=True)
class DtypeCodecs:
    """The codec chain for arrays whose data type matches a pattern.

    Attributes:
        dtype: An `fnmatch.fnmatchcase` pattern over the numpy dtype name, such
            as ``"float*"``, ``"uint8"`` or ``"datetime64*"``.
        codecs: The v3 codec chain of one chunk, ``bytes`` first, without
            ``sharding_indexed``: shards are declared on the layout.

    Raises:
        TypeError: The pattern is not a string, or a codec is not a mapping with a string name.
        ValueError: The pattern or the chain is empty.
    """

    dtype: str
    codecs: tuple[Mapping[str, Any], ...]

    def __post_init__(self) -> None:
        if not isinstance(self.dtype, str):
            raise TypeError(f"DtypeCodecs.dtype must be a pattern string, got {self.dtype!r}")
        if not self.dtype:
            raise ValueError("DtypeCodecs.dtype must not be empty")
        object.__setattr__(self, "codecs", _frozen_codecs(self.codecs, "DtypeCodecs.codecs"))
        if not self.codecs:
            raise ValueError("DtypeCodecs.codecs must hold at least one codec")

    def to_json(self) -> dict[str, Any]:
        """Return the recipe form of the entry."""
        return {"dtype": self.dtype, "codecs": _thaw(self.codecs)}


@dataclass(frozen=True)
class ArrayLayout:
    """How one array is stored: chunks, shards, codecs, key encoding and format.

    Sizes are keyed by dimension name, and every dimension of a matched array
    needs one. A declared size is used as given, even above the extent.

    Attributes:
        chunks: Chunk size per dimension, or `STORED`.
        shards: Shard size per dimension, `STORED`, or ``None`` for unsharded.
            Each shard size must be a multiple of the chunk size.
        codecs: Codec chains by dtype pattern, the first match wins, or `STORED`.
        chunk_key_encoding: The key encoding, or ``None`` for the format's own:
            ``default`` with ``/`` in format 3, ``v2`` with ``.`` in format 2.
        zarr_format: ``3``, or ``2`` for a v2 export.

    Raises:
        TypeError: A field has the wrong type.
        ValueError: A size is neither positive nor `FULL_EXTENT`, or the format is not 2 or 3.

    Examples:
        Daily shards of 1024 by 1024 chunks on an hourly cube:

            ArrayLayout(
                chunks={"time": 1, "lat": 1024, "lon": 1024},
                shards={"time": Hours(24), "lat": 1024, "lon": 1024},
            )
    """

    chunks: Mapping[str, Size] | Stored
    shards: Mapping[str, Size] | Stored | None = None
    codecs: tuple[DtypeCodecs, ...] | Stored = STORED
    chunk_key_encoding: KeyEncoding | None = None
    zarr_format: int = 3

    def __post_init__(self) -> None:
        object.__setattr__(self, "chunks", _frozen_sizes(self.chunks, "chunks"))
        if self.shards is not None:
            object.__setattr__(self, "shards", _frozen_sizes(self.shards, "shards"))
        if not isinstance(self.codecs, Stored):
            codecs = tuple(self.codecs)
            if not codecs or not all(isinstance(entry, DtypeCodecs) for entry in codecs):
                raise TypeError("ArrayLayout.codecs must be STORED or DtypeCodecs entries")
            object.__setattr__(self, "codecs", codecs)
        if self.chunk_key_encoding is not None and not isinstance(
            self.chunk_key_encoding, KeyEncoding
        ):
            raise TypeError("ArrayLayout.chunk_key_encoding must be a KeyEncoding or None")
        if not _is_int(self.zarr_format) or self.zarr_format not in (2, 3):
            raise ValueError(f"ArrayLayout.zarr_format must be 2 or 3, got {self.zarr_format!r}")

    def to_json(self) -> dict[str, Any]:
        """Return the recipe form of the layout."""
        return {
            "chunks": _sizes_json(self.chunks),
            "shards": None if self.shards is None else _sizes_json(self.shards),
            "codecs": (
                STORED.value
                if isinstance(self.codecs, Stored)
                else [entry.to_json() for entry in self.codecs]
            ),
            "chunk_key_encoding": (
                None if self.chunk_key_encoding is None else self.chunk_key_encoding.to_json()
            ),
            "zarr_format": self.zarr_format,
        }


@dataclass(frozen=True)
class LayoutRule:
    """One rule of a profile: which arrays it selects and the layout they get.

    A rule selects an array when every selector it holds matches.

    Attributes:
        layout: The layout of the selected arrays.
        array: An `fnmatch.fnmatchcase` pattern over the array path, such as
            ``"AOD_*"``; ``*`` also matches ``/``.
        dims: One `fnmatch.fnmatchcase` pattern per dimension name; selects
            arrays of that rank only.

    Raises:
        TypeError: A field has the wrong type.
        ValueError: The rule holds neither selector.
    """

    layout: ArrayLayout
    array: str | None = None
    dims: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.layout, ArrayLayout):
            raise TypeError("LayoutRule.layout must be an ArrayLayout")
        if self.array is not None and not isinstance(self.array, str):
            raise TypeError(f"LayoutRule.array must be a pattern string, got {self.array!r}")
        if self.dims is not None:
            dims = (self.dims,) if isinstance(self.dims, str) else tuple(self.dims)
            if not all(isinstance(name, str) for name in dims):
                raise TypeError("LayoutRule.dims must hold pattern strings")
            object.__setattr__(self, "dims", dims)
        if self.array is None and self.dims is None:
            raise ValueError("LayoutRule needs an array pattern, dims patterns, or both")

    def selects(self, path: str, dimension_names: tuple[str, ...] | None) -> bool:
        """Return whether the rule selects the array at *path* with these dimension names."""
        if self.array is not None and not fnmatchcase(path, self.array):
            return False
        if self.dims is None:
            return True
        return (
            dimension_names is not None
            and len(dimension_names) == len(self.dims)
            and all(fnmatchcase(n, p) for n, p in zip(dimension_names, self.dims, strict=True))
        )

    def to_json(self) -> dict[str, Any]:
        """Return the recipe form of the rule."""
        return {
            "array": self.array,
            "dims": None if self.dims is None else list(self.dims),
            "layout": self.layout.to_json(),
        }


@dataclass(frozen=True)
class LayoutProfile:
    """A named layout: ordered rules, the first rule that selects an array wins.

    Every rule names the same format, so one profile never mixes v2 and v3.

    Attributes:
        name: The profile name.
        rules: The rules, in the order they are tried.

    Raises:
        TypeError: A rule is not a `LayoutRule`.
        ValueError: The name or the rules are empty, or the rules mix formats.
    """

    name: str
    rules: tuple[LayoutRule, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError(f"LayoutProfile.name must be a non-empty string, got {self.name!r}")
        rules = tuple(self.rules)
        if not rules:
            raise ValueError("LayoutProfile.rules must hold at least one rule")
        if not all(isinstance(rule, LayoutRule) for rule in rules):
            raise TypeError("LayoutProfile.rules must hold LayoutRule entries")
        formats = {rule.layout.zarr_format for rule in rules}
        if len(formats) > 1:
            raise ValueError(f"LayoutProfile {self.name!r} mixes Zarr formats {sorted(formats)}")
        object.__setattr__(self, "rules", rules)

    @property
    def zarr_format(self) -> int:
        """The Zarr format every rule writes."""
        return self.rules[0].layout.zarr_format

    def to_json(self) -> dict[str, Any]:
        """Return the recipe: the name and the rules, in order."""
        return {"name": self.name, "rules": [rule.to_json() for rule in self.rules]}

    @property
    def digest(self) -> str:
        """The recipe digest: ``sha256:<hex>`` of the canonical JSON of `to_json`."""
        return _digest(self.to_json())


@dataclass(frozen=True)
class ArrayDescription:
    """One array of a store, as resolution and planning read it.

    Attributes:
        path: The array path, ``/``-separated, without a leading slash.
        shape: The shape.
        dtype: The numpy dtype string, such as ``"<f4"`` or ``"<M8[ns]"``.
        dimension_names: One name per axis, or ``None`` when the array has none.
        chunks: The stored chunk shape, inner chunks for a sharded array.
        shards: The stored shard shape, or ``None`` when unsharded.
        codecs: The stored v3 codec chain of one chunk, without ``sharding_indexed``,
            or ``None`` when not known.
        stored_bytes: The bytes of every stored chunk object together, or ``None``.
        codecs_after_sharding: The stored codecs that follow ``sharding_indexed``.
            Empty when the array has none or is unsharded.

    Raises:
        TypeError: A field has the wrong type.
        ValueError: A size is out of range, a rank differs from the shape's, or
            codecs follow sharding on an unsharded array.
    """

    path: str
    shape: tuple[int, ...]
    dtype: str
    dimension_names: tuple[str, ...] | None
    chunks: tuple[int, ...]
    shards: tuple[int, ...] | None = None
    codecs: tuple[Mapping[str, Any], ...] | None = None
    stored_bytes: int | None = None
    codecs_after_sharding: tuple[Mapping[str, Any], ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.path, str):
            raise TypeError(f"ArrayDescription.path must be a string, got {self.path!r}")
        if not isinstance(self.dtype, str):
            raise TypeError(f"ArrayDescription.dtype must be a string, got {self.dtype!r}")
        shape = _int_tuple(self.shape, "shape", minimum=0)
        object.__setattr__(self, "shape", shape)
        object.__setattr__(self, "chunks", _int_tuple(self.chunks, "chunks", minimum=1))
        if len(self.chunks) != len(shape):
            raise ValueError(f"array {self.path!r}: chunks {self.chunks} do not fit shape {shape}")
        if self.shards is not None:
            object.__setattr__(self, "shards", _int_tuple(self.shards, "shards", minimum=1))
            if len(self.shards) != len(shape):
                raise ValueError(
                    f"array {self.path!r}: shards {self.shards} do not fit shape {shape}"
                )
        if self.dimension_names is not None:
            names = tuple(self.dimension_names)
            if not all(isinstance(name, str) for name in names) or len(names) != len(shape):
                raise ValueError(
                    f"array {self.path!r}: dimension_names {names} are not one name per axis"
                )
            object.__setattr__(self, "dimension_names", names)
        if self.codecs is not None:
            codecs = _frozen_codecs(self.codecs, "ArrayDescription.codecs")
            object.__setattr__(self, "codecs", codecs)
        if self.stored_bytes is not None and not (
            _is_int(self.stored_bytes) and self.stored_bytes >= 0
        ):
            raise ValueError(
                f"array {self.path!r}: stored_bytes must be a count of bytes, got {self.stored_bytes!r}"
            )
        after = _frozen_codecs(self.codecs_after_sharding, "ArrayDescription.codecs_after_sharding")
        if after and self.shards is None:
            raise ValueError(f"array {self.path!r}: codecs follow sharding, but it has no shards")
        object.__setattr__(self, "codecs_after_sharding", after)


@dataclass(frozen=True)
class ResolvedArrayLayout:
    """The concrete layout of one array: integer sizes, nothing left to resolve.

    Attributes:
        path: The array path.
        shape: The shape the layout was resolved against.
        dtype: The numpy dtype name, such as ``"float32"``.
        dimension_names: One name per axis, or ``None`` when the array has none.
        chunks: The chunk shape, inner chunks when sharded.
        shards: The shard shape, or ``None`` when unsharded.
        codecs: The v3 codec chain of one chunk, normalized, without ``sharding_indexed``.
        index_codecs: The codec chain of the shard index, or ``None`` when unsharded.
        chunk_key_encoding: The key encoding.
        zarr_format: ``3`` or ``2``.
        codecs_after_sharding: The codecs that follow ``sharding_indexed``, normalized.
            Empty when unsharded.

    Raises:
        TypeError: A codec chain is not a sequence of codec mappings of JSON values.
        ValueError: ``index_codecs`` is given without shards, or missing with them, or
            codecs follow sharding without shards.
    """

    path: str
    shape: tuple[int, ...]
    dtype: str
    dimension_names: tuple[str, ...] | None
    chunks: tuple[int, ...]
    shards: tuple[int, ...] | None
    codecs: tuple[Mapping[str, Any], ...]
    index_codecs: tuple[Mapping[str, Any], ...] | None
    chunk_key_encoding: KeyEncoding
    zarr_format: int
    codecs_after_sharding: tuple[Mapping[str, Any], ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "shape", tuple(self.shape))
        object.__setattr__(self, "chunks", tuple(self.chunks))
        if self.shards is not None:
            object.__setattr__(self, "shards", tuple(self.shards))
        if self.dimension_names is not None:
            object.__setattr__(self, "dimension_names", tuple(self.dimension_names))
        object.__setattr__(
            self, "codecs", _frozen_codecs(self.codecs, "ResolvedArrayLayout.codecs")
        )
        if (self.index_codecs is None) != (self.shards is None):
            raise ValueError(
                f"array {self.path!r}: index_codecs must be given exactly when shards are"
            )
        if self.index_codecs is not None:
            index = _frozen_codecs(self.index_codecs, "ResolvedArrayLayout.index_codecs")
            object.__setattr__(self, "index_codecs", index)
        after = _frozen_codecs(
            self.codecs_after_sharding, "ResolvedArrayLayout.codecs_after_sharding"
        )
        if after and self.shards is None:
            raise ValueError(f"array {self.path!r}: codecs follow sharding, but it has no shards")
        object.__setattr__(self, "codecs_after_sharding", after)

    @property
    def unit(self) -> tuple[int, ...]:
        """The stored unit one writer owns: the shard, or the chunk when unsharded."""
        return self.chunks if self.shards is None else self.shards

    def to_json(self) -> dict[str, Any]:
        """Return the layout as a JSON object."""
        return {
            "path": self.path,
            "shape": list(self.shape),
            "dtype": self.dtype,
            "dimension_names": (
                None if self.dimension_names is None else list(self.dimension_names)
            ),
            "chunks": list(self.chunks),
            "shards": None if self.shards is None else list(self.shards),
            "codecs": _thaw(self.codecs),
            "index_codecs": None if self.index_codecs is None else _thaw(self.index_codecs),
            "codecs_after_sharding": _thaw(self.codecs_after_sharding),
            "chunk_key_encoding": self.chunk_key_encoding.to_json(),
            "zarr_format": self.zarr_format,
        }


@dataclass(frozen=True)
class ResolvedLayout:
    """A profile resolved against every array of a store.

    Attributes:
        profile: The profile name.
        recipe_digest: The profile's recipe digest.
        arrays: One layout per array, sorted by path.
    """

    profile: str
    recipe_digest: str
    arrays: tuple[ResolvedArrayLayout, ...]

    @property
    def digest(self) -> str:
        """The resolved-plan digest: ``sha256:<hex>`` of the canonical JSON of the arrays.

        The profile name and the recipe stay out, so two recipes that resolve
        alike share the digest.
        """
        return _digest({"arrays": [array.to_json() for array in self.arrays]})

    def to_json(self) -> dict[str, Any]:
        """Return the record form: profile, both digests and every array layout."""
        return {
            "profile": self.profile,
            "recipe_digest": self.recipe_digest,
            "digest": self.digest,
            "arrays": [array.to_json() for array in self.arrays],
        }


@dataclass(frozen=True)
class LayoutRefusal:
    """One reason a layout cannot be planned.

    Attributes:
        path: The array path, or ``""`` for a refusal of the whole plan.
        message: The refusal sentence.
    """

    path: str
    message: Message


class LayoutRefusedError(ConfigurationError):
    """A layout refuses at plan time, before any write.

    The message lists every refusal, across every array.

    Attributes:
        refusals: Each refusal, in array order.
    """

    def __init__(self, refusals: Iterable[LayoutRefusal]) -> None:
        """Build the error from its refusals.

        Args:
            refusals: At least one refusal.
        """
        self.refusals = tuple(refusals)
        super().__init__(Message.join(" ", (refusal.message for refusal in self.refusals)))

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), (self.refusals,), self.__dict__)


class Strategy(StrEnum):
    """How an array is copied into its target layout.

    Attributes:
        DIRECT_PULL: Each worker reads the source region of each of its target
            units and writes the unit.
        BAND_PULL: The workers read one band of whole target units at a time into
            a shared buffer; each writes its own units from it.
        TWO_STAGE: The workers copy the source into a scratch array in read
            bands, then the scratch into the target in write bands. Each source
            chunk is decoded once.
    """

    DIRECT_PULL = "direct_pull"
    BAND_PULL = "band_pull"
    TWO_STAGE = "two_stage"


@dataclass(frozen=True)
class Buffer:
    """One kind of buffer a plan holds at its peak.

    Attributes:
        name: What the buffer holds.
        count: How many are held at once.
        nbytes: The bytes of one.
    """

    name: str
    count: int
    nbytes: int

    @property
    def total(self) -> int:
        """The bytes of every one together."""
        return self.count * self.nbytes


@dataclass(frozen=True)
class UnitEncoding:
    """The most bytes that encoding one target unit holds.

    Every inner chunk counts at full size, and every codec at its worst-case
    expansion. `unit_encoding` builds it from a resolved layout.

    Attributes:
        chunks: The inner chunks of one shard, or ``1`` when unsharded.
        chunk_encoded: The most bytes one encoded chunk takes.
        chunk_stages: The bytes one chunk's encoding holds besides its output:
            one decoded copy and every codec output but the last.
        index_encoded: The bytes of the encoded shard index, or ``0`` when unsharded.
        index_stages: The bytes the index encoding holds besides its output.
        after_growth: The most bytes the codecs after sharding add to the joined shard.
        after_stages: The bytes the codecs after sharding hold besides their output:
            the joined shard and every codec output but the last.

    Raises:
        ValueError: A count is not an integer of at least 0, or `chunks` is below 1.
    """

    chunks: int
    chunk_encoded: int
    chunk_stages: int
    index_encoded: int
    index_stages: int
    after_growth: int = 0
    after_stages: int = 0

    def __post_init__(self) -> None:
        counts = (self.chunks, self.chunk_encoded, self.chunk_stages)
        counts += (self.index_encoded, self.index_stages, self.after_growth, self.after_stages)
        if not all(_is_int(count) and count >= 0 for count in counts) or self.chunks < 1:
            raise ValueError(f"UnitEncoding counts must be integers of at least 0, got {self!r}")

    @property
    def joined(self) -> int:
        """The most bytes every encoded chunk and the index take together."""
        return self.chunks * self.chunk_encoded + self.index_encoded

    @property
    def encoded(self) -> int:
        """The most bytes the encoded unit takes: the joined shard and the codecs after it."""
        return self.joined + self.after_growth


@dataclass(frozen=True)
class ArrayPlan:
    """How one array is copied, and what the copy costs.

    Target units are numbered in C order over the unit grid; unit ``k`` is
    written by worker ``k % workers`` only. A band is a region of whole target
    units, numbered the same way over the band grid.

    Attributes:
        path: The array path.
        strategy: The copy strategy.
        workers: The worker count.
        unit: The target unit shape: the shard, or the chunk when unsharded.
        unit_count: The number of target units.
        band: The write band: the unit for a direct pull, the shared band for a
            band pull, the stage-two band for a two-stage copy.
        read_band: The stage-one band of a two-stage copy, a multiple of the
            source chunk; ``None`` otherwise.
        scratch_chunks: The chunk shape of the scratch array, encoded through
            `SCRATCH_CODECS`; ``None`` without one.
        source_chunk_count: The number of source chunks.
        decodes: The source chunk decodes the copy makes.
        decoded_bytes: The bytes those decodes produce.
        bytes_read: Estimated source bytes read, from the stored bytes; ``None`` when unknown.
        scratch_bytes: The bytes of the scratch array, uncompressed; written once, read once.
        buffers: The buffers held at the peak.
    """

    path: str
    strategy: Strategy
    workers: int
    unit: tuple[int, ...]
    unit_count: int
    band: tuple[int, ...]
    read_band: tuple[int, ...] | None
    scratch_chunks: tuple[int, ...] | None
    source_chunk_count: int
    decodes: int
    decoded_bytes: int
    bytes_read: int | None
    scratch_bytes: int
    buffers: tuple[Buffer, ...]

    @property
    def amplification(self) -> float:
        """Decodes per source chunk; ``0.0`` for an array with no chunk."""
        return self.decodes / self.source_chunk_count if self.source_chunk_count else 0.0

    @property
    def expected_rss(self) -> int:
        """The bytes of the planned buffers at the peak; the interpreter and source read buffers excluded."""
        return sum(buffer.total for buffer in self.buffers)

    def to_json(self) -> dict[str, Any]:
        """Return the plan as a JSON object, for a dry run or a journal."""
        return {
            "path": self.path,
            "strategy": self.strategy.value,
            "workers": self.workers,
            "unit": list(self.unit),
            "unit_count": self.unit_count,
            "band": list(self.band),
            "read_band": None if self.read_band is None else list(self.read_band),
            "scratch_chunks": None if self.scratch_chunks is None else list(self.scratch_chunks),
            "source_chunk_count": self.source_chunk_count,
            "decodes": self.decodes,
            "amplification": self.amplification,
            "decoded_bytes": self.decoded_bytes,
            "bytes_read": self.bytes_read,
            "scratch_bytes": self.scratch_bytes,
            "expected_rss": self.expected_rss,
            "buffers": [
                {"name": b.name, "count": b.count, "nbytes": b.nbytes} for b in self.buffers
            ],
        }


@dataclass(frozen=True)
class RechunkPlan:
    """The copy plan of every array, one array after another.

    Every array's workers share the one memory budget; an array's scratch is
    removed before the next array starts. The budget and the expected RSS are plan
    figures: source-side read buffers of the store library are not included.

    Attributes:
        layout: The resolved target layout.
        memory_budget: The bytes the planned buffers of an array may hold together.
        workers: The worker count.
        arrays: One plan per array, in the layout's order.
    """

    layout: ResolvedLayout
    memory_budget: int
    workers: int
    arrays: tuple[ArrayPlan, ...]

    @property
    def expected_rss(self) -> int:
        """The largest buffer peak of any array."""
        return max((plan.expected_rss for plan in self.arrays), default=0)

    @property
    def scratch_bytes(self) -> int:
        """The largest scratch array of any array."""
        return max((plan.scratch_bytes for plan in self.arrays), default=0)

    @property
    def decodes(self) -> int:
        """The source chunk decodes of every array together."""
        return sum(plan.decodes for plan in self.arrays)

    @property
    def amplification(self) -> float:
        """Decodes per source chunk over every array; ``0.0`` with no chunk."""
        chunks = sum(plan.source_chunk_count for plan in self.arrays)
        return self.decodes / chunks if chunks else 0.0

    @property
    def bytes_read(self) -> int | None:
        """Estimated source bytes read over every array; ``None`` when one is unknown."""
        values = [plan.bytes_read for plan in self.arrays]
        return None if any(value is None for value in values) else sum(v or 0 for v in values)

    def to_json(self) -> dict[str, Any]:
        """Return the plan as a JSON object, for a dry run or a journal."""
        return {
            "layout_digest": self.layout.digest,
            "memory_budget": self.memory_budget,
            "workers": self.workers,
            "expected_rss": self.expected_rss,
            "scratch_bytes": self.scratch_bytes,
            "decodes": self.decodes,
            "amplification": self.amplification,
            "bytes_read": self.bytes_read,
            "arrays": [plan.to_json() for plan in self.arrays],
        }


# --- helpers -------------------------------------------------------------------

# Decision L10 (2026-11-08): the codecs a target may use; sharding is declared through shards.
_ADMITTED_CODECS: Final = frozenset({"bytes", "zstd", "blosc", "crc32c"})
# The bytes-to-bytes codecs of L10, the only ones that can follow sharding_indexed.
_AFTER_SHARDING: Final = _ADMITTED_CODECS - {"bytes"}
# Decision L10 (2026-11-08), amended 2026-12-04: fixed-width strings (S, U) are admitted.
_ADMITTED_KINDS: Final = frozenset("biufmMSU")
_SECONDS_PER_HOUR: Final = 3600
# zarr's ShardingCodec default, and the spec's recommended index chain.
_SHARD_INDEX_CODECS: Final = (
    {"name": "bytes", "configuration": {"endian": "little"}},
    {"name": "crc32c", "configuration": {}},
)
# One shard index entry: a uint64 offset and a uint64 length.
_INDEX_ENTRY_BYTES: Final = 16
# ZSTD_COMPRESSBOUND in zstd.h: n + n/256, plus (128 KiB - n) / 2048 below 128 KiB.
_ZSTD_SMALL_INPUT: Final = 128 * 1024
# BLOSC_MAX_OVERHEAD in c-blosc's blosc.h, the destination margin numcodecs allocates.
_BLOSC_MAX_OVERHEAD: Final = 16
_CRC32C_BYTES: Final = 4
_JSON_SCALARS: Final = (str, int, float, bool, type(None))


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _freeze(value: Any, label: str) -> Any:
    """Return *value* with every mapping read-only and every list a tuple, all the way down.

    Raises:
        TypeError: A leaf is not a JSON scalar.
    """
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item, label) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item, label) for item in value)
    if not isinstance(value, _JSON_SCALARS):
        raise TypeError(f"{label} must hold JSON values only, got {value!r}")
    return value


def _thaw(value: Any) -> Any:
    """Return a detached mutable copy of a frozen tree, with dicts and lists."""
    if isinstance(value, Mapping):
        return {key: _thaw(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_thaw(item) for item in value]
    return value


def _digest(payload: dict[str, Any]) -> str:
    return f"sha256:{hashlib.sha256(canonical_json_bytes(payload)).hexdigest()}"


def _int_tuple(value: Any, label: str, *, minimum: int) -> tuple[int, ...]:
    items = tuple(value) if isinstance(value, Sequence) and not isinstance(value, str) else None
    if items is None or not all(_is_int(item) for item in items):
        raise TypeError(f"{label} must be a sequence of integers, got {value!r}")
    if any(item < minimum for item in items):
        raise ValueError(f"{label} must hold integers of at least {minimum}, got {value!r}")
    return items


def _frozen_codecs(codecs: Any, label: str) -> tuple[Mapping[str, Any], ...]:
    entries = tuple(codecs) if isinstance(codecs, Sequence) else None
    if entries is None or not all(
        isinstance(entry, Mapping) and isinstance(entry.get("name"), str) for entry in entries
    ):
        raise TypeError(f"{label} must be a sequence of codec mappings with a string name")
    return tuple(_freeze(entry, label) for entry in entries)


def _frozen_sizes(sizes: Any, label: str) -> Mapping[str, Size] | Stored:
    if isinstance(sizes, Stored):
        return sizes
    if not isinstance(sizes, Mapping) or not all(isinstance(key, str) and key for key in sizes):
        raise TypeError(f"ArrayLayout.{label} must be STORED or a mapping of dimension names")
    for name, size in sizes.items():
        if isinstance(size, Hours):
            continue
        if not _is_int(size):
            raise TypeError(f"ArrayLayout.{label}[{name!r}] must be an int or Hours, got {size!r}")
        if size < 1 and size != FULL_EXTENT:
            raise ValueError(
                f"ArrayLayout.{label}[{name!r}] must be positive or FULL_EXTENT, got {size}"
            )
    return MappingProxyType(dict(sizes))


def _sizes_json(sizes: Mapping[str, Size] | Stored) -> Any:
    if isinstance(sizes, Stored):
        return sizes.value
    return {
        name: size.to_json() if isinstance(size, Hours) else size for name, size in sizes.items()
    }


def _refusal(path: str, template: str, **parts: object) -> LayoutRefusal:
    return LayoutRefusal(path, Message(template, array_path=path, **parts))


# --- resolution ----------------------------------------------------------------


def _resolve_sizes(
    array: ArrayDescription,
    sizes: Mapping[str, Size],
    label: str,
    time_steps: Mapping[str, int],
    refusals: list[LayoutRefusal],
) -> tuple[int, ...] | None:
    """Turn declared sizes into integers along each axis; refusals go to *refusals*."""
    names = array.dimension_names
    if names is None:
        refusals.append(
            _refusal(
                array.path,
                "Array {array_path!r} has no dimension names, so its {label} sizes cannot be matched.",
                label=label,
            )
        )
        return None
    missing = [name for name in names if name not in sizes]
    if missing:
        refusals.append(
            _refusal(
                array.path,
                "Array {array_path!r}: the {label} declare no size for dimensions {missing}.",
                label=label,
                missing=", ".join(missing),
            )
        )
        return None
    resolved: list[int] = []
    failed = False
    for name, extent in zip(names, array.shape, strict=True):
        size = sizes[name]
        if isinstance(size, Hours):
            step = _hours_to_steps(array.path, name, size, label, time_steps, refusals)
            failed = failed or step is None
            resolved.append(step or 0)
        elif size == FULL_EXTENT:
            if extent == 0:
                refusals.append(
                    _refusal(
                        array.path,
                        "Array {array_path!r}: the full extent of {dimension!r} is empty, so it gives no {label} size.",
                        dimension=name,
                        label=label,
                    )
                )
                failed = True
            resolved.append(extent)
        else:
            # A declared size is used as given, never clipped to the extent.
            resolved.append(size)
    return None if failed else tuple(resolved)


def _hours_to_steps(
    path: str,
    dimension: str,
    size: Hours,
    label: str,
    time_steps: Mapping[str, int],
    refusals: list[LayoutRefusal],
) -> int | None:
    # Decision L9 (2026-11-08): hours only on a regular, described time axis; steps always.
    cadence = time_steps.get(dimension)
    if cadence is None:
        refusals.append(
            _refusal(
                path,
                "Array {array_path!r}: {hours} hours of {label} on {dimension!r} need a regular, "
                "described time axis; give a step count instead.",
                hours=size.hours,
                label=label,
                dimension=dimension,
            )
        )
        return None
    seconds = size.hours * _SECONDS_PER_HOUR
    if seconds % cadence:
        refusals.append(
            _refusal(
                path,
                "Array {array_path!r}: {hours} hours of {label} on {dimension!r} are not a whole "
                "number of {cadence} s steps.",
                hours=size.hours,
                label=label,
                dimension=dimension,
                cadence=cadence,
            )
        )
        return None
    return seconds // cadence


def _shard_problems(
    names: Sequence[str] | None, chunks: Sequence[int], shards: Sequence[int]
) -> list[str]:
    """Name each axis whose shard is not a multiple of its chunk.

    The same rule as the template config: a shard below its chunk, or not a
    whole multiple of it, is refused. Unnamed axes are labelled by position.
    """
    labels = names if names is not None else [f"axis {axis}" for axis in range(len(chunks))]
    return [
        f"{label}: shard={shard}, chunk={chunk}"
        for label, chunk, shard in zip(labels, chunks, shards, strict=True)
        if shard < chunk or shard % chunk != 0
    ]


def _check_codecs(
    path: str, codecs: Sequence[Mapping[str, Any]], dtype: np.dtype[Any]
) -> Message | None:
    """Refuse a chain outside L10, or one *dtype* cannot use.

    L10 admits ``bytes`` first, then zstd, blosc or crc32c. A multi-byte dtype
    needs a ``bytes`` endian.
    """
    names = [codec.get("name") for codec in codecs]
    outside = sorted({str(name) for name in names if name not in _ADMITTED_CODECS})
    if outside:
        hint = (
            " Declare shards on the layout instead of sharding_indexed."
            if "sharding_indexed" in outside
            else ""
        )
        return Message(
            "Array {array_path!r}: codecs {codecs} are outside bytes, zstd, blosc and crc32c.{hint}",
            array_path=path,
            codecs=", ".join(outside),
            hint=hint,
        )
    if not names or names[0] != "bytes" or names.count("bytes") != 1:
        return Message(
            "Array {array_path!r}: the codec chain {chain} must start with one bytes codec.",
            array_path=path,
            chain=", ".join(str(name) for name in names),
        )
    return _invalid_codec(path, codecs, dtype)


def _check_codecs_after_sharding(
    path: str, codecs: Sequence[Mapping[str, Any]], dtype: np.dtype[Any]
) -> Message | None:
    """Refuse codecs after ``sharding_indexed`` other than valid zstd, blosc or crc32c."""
    outside = sorted(
        {str(codec.get("name")) for codec in codecs if codec.get("name") not in _AFTER_SHARDING}
    )
    if outside:
        return Message(
            "Array {array_path!r}: codecs {codecs} after sharding_indexed are outside zstd, "
            "blosc and crc32c.",
            array_path=path,
            codecs=", ".join(outside),
        )
    return _invalid_codec(path, codecs, dtype)


def _invalid_codec(
    path: str, codecs: Sequence[Mapping[str, Any]], dtype: np.dtype[Any]
) -> Message | None:
    """Refuse the first codec whose keys or configuration the installed Zarr refuses."""
    for codec in codecs:
        extra = sorted(set(codec) - {"name", "configuration"})
        configuration = codec.get("configuration", {})
        problem: str | None = None
        if extra:
            problem = f"keys {', '.join(extra)} are not name or configuration"
        elif not isinstance(configuration, Mapping):
            problem = "its configuration is not an object"
        else:
            try:
                parsed = get_codec_class(str(codec["name"])).from_dict(_thaw(codec))
            except (TypeError, ValueError, KeyError) as exc:
                problem = str(exc)
            else:
                # zarr refuses this at array creation; refuse it at plan time.
                if isinstance(parsed, BytesCodec) and dtype.itemsize > 1 and parsed.endian is None:
                    problem = f"dtype {_dtype_spelling(dtype)} has several bytes, so bytes needs an endian"
        if problem is not None:
            return Message(
                "Array {array_path!r}: codec {codec} is not valid: {problem}.",
                array_path=path,
                codec=str(codec["name"]),
                problem=problem,
            )
    return None


def _dtype_spelling(dtype: np.dtype[Any]) -> str:
    """Return ``dtype.str`` for a fixed-width string, else ``dtype.name``, which journals key on."""
    return dtype.str if dtype.kind in "SU" else dtype.name


def _v3_data_type(dtype: np.dtype[Any]) -> Any:
    if dtype.kind in "mM":
        unit, count = np.datetime_data(dtype)
        name = "numpy.datetime64" if dtype.kind == "M" else "numpy.timedelta64"
        return {"name": name, "configuration": {"unit": unit, "scale_factor": count}}
    if dtype.kind == "U":
        return "fixed_length_utf32"
    if dtype.kind == "S":
        return "null_terminated_bytes"
    return dtype.name


def _neutral_fill(dtype: np.dtype[Any]) -> Any:
    # The layout carries no fill; the export checks the real fill on the real documents.
    if dtype.kind in "SU":
        return ""
    if dtype.kind == "b":
        return False
    if dtype.kind in "iu":
        return 0
    if dtype.kind == "f":
        return 0.0
    return -(2**63)


def _v2_refusals(layout: ResolvedArrayLayout, dtype: np.dtype[Any]) -> list[LayoutRefusal]:
    """Run the crosswalk's v3-to-v2 rows on the target array's would-be ``zarr.json``."""
    codecs: list[Any] = _thaw(layout.codecs)
    grid = list(layout.chunks)
    if layout.shards is not None:
        grid = list(layout.shards)
        codecs = [
            {
                "name": "sharding_indexed",
                "configuration": {
                    "chunk_shape": list(layout.chunks),
                    "codecs": codecs,
                    "index_codecs": _thaw(layout.index_codecs),
                    "index_location": "end",
                },
            },
            *_thaw(layout.codecs_after_sharding),
        ]
    document = {
        "shape": list(layout.shape),
        "data_type": _v3_data_type(dtype),
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": grid}},
        "chunk_key_encoding": layout.chunk_key_encoding.to_json(),
        "fill_value": _neutral_fill(dtype),
        "codecs": codecs,
        "attributes": {},
        "dimension_names": layout.to_json()["dimension_names"],
        "zarr_format": 3,
        "node_type": "array",
    }
    view = NodeView(
        path=layout.path,
        zarr_format=3,
        node_type="array",
        document=document,
        attributes={},
        dimension_names=document["dimension_names"],
        fill_value=document["fill_value"],
        physical={},
        extensions={},
    )
    try:
        to_v2(view)
    except CrosswalkRefusedError as exc:
        return [LayoutRefusal(layout.path, refusal.message) for refusal in exc.refusals]
    return []


def _resolve_array(
    profile: LayoutProfile,
    array: ArrayDescription,
    time_steps: Mapping[str, int],
    refusals: list[LayoutRefusal],
) -> ResolvedArrayLayout | None:
    path = array.path
    try:
        dtype = np.dtype(array.dtype)
    except TypeError:
        dtype = None
    if (
        dtype is None
        or dtype.kind not in _ADMITTED_KINDS
        or (dtype.kind in "mM" and np.datetime_data(dtype)[0] == "generic")
    ):
        refusals.append(
            _refusal(
                path,
                "Array {array_path!r} has dtype {dtype}; a layout change admits numeric, "
                "datetime and fixed-width string dtypes only.",
                dtype=array.dtype,
            )
        )
        return None
    try:
        parse_dtype(dtype, zarr_format=3)
    except ValueError:
        refusals.append(
            _refusal(
                path,
                "Array {array_path!r} has dtype {dtype}, which the installed Zarr cannot store.",
                dtype=_dtype_spelling(dtype),
            )
        )
        return None
    rule = next((r for r in profile.rules if r.selects(path, array.dimension_names)), None)
    if rule is None:
        refusals.append(
            _refusal(
                path,
                "No rule of profile {profile!r} selects array {array_path!r}.",
                profile=profile.name,
            )
        )
        return None
    names = array.dimension_names
    if names is not None and len(set(names)) != len(names):
        refusals.append(
            _refusal(path, "Array {array_path!r} repeats a dimension name, so sizes are ambiguous.")
        )
        return None
    layout = rule.layout
    count = len(refusals)

    if isinstance(layout.chunks, Stored):
        chunks: tuple[int, ...] | None = array.chunks
    elif not array.shape:
        # A scalar has no axis for a declared map to size.
        chunks = ()
    else:
        chunks = _resolve_sizes(array, layout.chunks, "chunks", time_steps, refusals)
    if isinstance(layout.shards, Stored):
        shards: tuple[int, ...] | None = array.shards
    elif layout.shards is None or not array.shape:
        shards = None
    else:
        shards = _resolve_sizes(array, layout.shards, "shards", time_steps, refusals)
        if shards is None:
            return None
    if chunks is None:
        return None
    if shards is not None:
        if not shards:
            refusals.append(_refusal(path, "Array {array_path!r} is a scalar; it takes no shards."))
            return None
        problems = _shard_problems(names, chunks, shards)
        if problems:
            refusals.append(
                _refusal(
                    path,
                    "Array {array_path!r}: each shard must be a multiple of its chunk per "
                    "dimension; got {problems}.",
                    problems=", ".join(problems),
                )
            )
            return None

    after: tuple[Mapping[str, Any], ...] = ()
    if isinstance(layout.codecs, Stored):
        if array.codecs is None:
            refusals.append(
                _refusal(
                    path, "Array {array_path!r} keeps its stored codecs, but they are not known."
                )
            )
            return None
        codecs = array.codecs
        # Stored codecs keep the ones after sharding too; declared codecs replace both.
        after = array.codecs_after_sharding
        if after and shards is None:
            refusals.append(
                _refusal(
                    path,
                    "Array {array_path!r} keeps its stored codecs, but its codecs {codecs} after "
                    "sharding_indexed need shards; declare the codecs or keep shards.",
                    codecs=", ".join(str(codec.get("name")) for codec in after),
                )
            )
            return None
    else:
        entry = next(
            (e for e in layout.codecs if fnmatchcase(_dtype_spelling(dtype), e.dtype)), None
        )
        if entry is None:
            refusals.append(
                _refusal(
                    path,
                    "Array {array_path!r}: no codecs entry of profile {profile!r} matches dtype {dtype}.",
                    profile=profile.name,
                    dtype=_dtype_spelling(dtype),
                )
            )
            return None
        codecs = entry.codecs
    problem = _check_codecs(path, codecs, dtype)
    if problem is None and after:
        problem = _check_codecs_after_sharding(path, after, dtype)
    if problem is not None:
        refusals.append(LayoutRefusal(path, problem))
        return None

    encoding = layout.chunk_key_encoding
    if encoding is None:
        encoding = KeyEncoding() if layout.zarr_format == 3 else KeyEncoding("v2", ".")
    resolved = ResolvedArrayLayout(
        path=path,
        shape=array.shape,
        dtype=_dtype_spelling(dtype),
        dimension_names=names,
        chunks=chunks,
        shards=shards,
        codecs=tuple(normalize_codec_dict(_thaw(codec)) for codec in codecs),
        index_codecs=None if shards is None else _SHARD_INDEX_CODECS,
        chunk_key_encoding=encoding,
        zarr_format=layout.zarr_format,
        codecs_after_sharding=tuple(normalize_codec_dict(_thaw(codec)) for codec in after),
    )
    if layout.zarr_format == 2:
        refusals.extend(_v2_refusals(resolved, dtype))
    return resolved if len(refusals) == count else None


def resolve_layout(
    profile: LayoutProfile,
    arrays: Iterable[ArrayDescription],
    *,
    time_steps: Mapping[str, int] | None = None,
) -> ResolvedLayout:
    """Resolve *profile* against every array of a store.

    Each array takes the layout of the first rule that selects it. Declared
    sizes are used as given, `FULL_EXTENT` takes the array's extent, and
    `Hours` become steps on a described regular time axis.

    Args:
        profile: The profile to apply.
        arrays: Every array of the store.
        time_steps: Seconds per step of each dimension the store describes as a
            regular time axis.

    Returns:
        The resolved layout, arrays sorted by path.

    Raises:
        LayoutRefusedError: An array cannot take the profile; the error lists every refusal.
        ValueError: Two arrays share a path, or a step is not a positive integer.
    """
    steps = dict(time_steps or {})
    for name, cadence in steps.items():
        if not _is_int(cadence) or cadence < 1:
            raise ValueError(f"time_steps[{name!r}] must be a positive integer, got {cadence!r}")
    ordered = sorted(arrays, key=lambda array: array.path)
    counts = Counter(array.path for array in ordered)
    duplicated = sorted(path for path, seen in counts.items() if seen > 1)
    if duplicated:
        raise ValueError(f"arrays share paths {duplicated}")
    refusals: list[LayoutRefusal] = []
    resolved = [_resolve_array(profile, array, steps, refusals) for array in ordered]
    if refusals:
        raise LayoutRefusedError(refusals)
    return ResolvedLayout(
        profile=profile.name,
        recipe_digest=profile.digest,
        arrays=tuple(layout for layout in resolved if layout is not None),
    )


# --- unit grid and worker assignment -----------------------------------------


def _ceil_div(numerator: int, denominator: int) -> int:
    return -(-numerator // denominator)


def unit_grid(shape: Sequence[int], unit: Sequence[int]) -> tuple[int, ...]:
    """Return the number of units along each axis; an empty axis has none."""
    return tuple(_ceil_div(int(n), int(u)) for n, u in zip(shape, unit, strict=True))


def unit_count(shape: Sequence[int], unit: Sequence[int]) -> int:
    """Return the number of units that cover *shape*; a scalar has one."""
    return math.prod(unit_grid(shape, unit))


def unit_region(
    shape: Sequence[int], unit: Sequence[int], index: int
) -> tuple[tuple[int, int], ...]:
    """Return the half-open region ``((start, stop), ...)`` of unit *index*.

    Units are numbered in C order; the last unit along an axis ends at the extent.

    Raises:
        IndexError: *index* is outside ``range(unit_count(shape, unit))``.
    """
    grid = unit_grid(shape, unit)
    if not 0 <= index < math.prod(grid):
        raise IndexError(f"unit {index} is outside the {math.prod(grid)} units of {tuple(shape)}")
    coords: list[int] = []
    rest = index
    for size in reversed(grid):
        rest, coord = divmod(rest, size)
        coords.append(coord)
    coords.reverse()
    return tuple(
        (c * int(u), min((c + 1) * int(u), int(n)))
        for c, u, n in zip(coords, unit, shape, strict=True)
    )


def region_units(
    shape: Sequence[int], unit: Sequence[int], region: Sequence[tuple[int, int]]
) -> tuple[int, ...]:
    """Return the indices of the units inside *region*, in C order.

    Raises:
        ValueError: The region does not start and end on unit boundaries.
    """
    grid = unit_grid(shape, unit)
    ranges: list[range] = []
    for (start, stop), u, n in zip(region, unit, shape, strict=True):
        if start % u or not (stop % u == 0 or stop == n) or not 0 <= start <= stop <= n:
            raise ValueError(f"region {tuple(region)} is not aligned to units {tuple(unit)}")
        ranges.append(range(start // u, _ceil_div(stop, u)))
    strides = [math.prod(grid[axis + 1 :]) for axis in range(len(grid))]
    return tuple(
        sum(c * s for c, s in zip(coords, strides, strict=True))
        for coords in itertools.product(*ranges)
    )


def worker_of(index: int, workers: int) -> int:
    """Return the one worker that writes unit *index*: ``index % workers``."""
    return index % workers


def worker_units(count: int, workers: int, worker: int) -> range:
    """Return the units of *worker* among *count* units: every ``workers``-th from *worker*."""
    return range(worker, count, workers)


# --- planner -----------------------------------------------------------------


def _touched(extent: int, band: int, chunk: int) -> int:
    """Chunks of size *chunk* touched, summed over the bands of width *band* along one axis."""
    if extent == 0:
        return 0
    if band >= extent or band % chunk == 0:
        # Each chunk lies in exactly one band.
        return _ceil_div(extent, chunk)
    starts = np.arange(0, extent, band, dtype=np.int64)
    stops = np.minimum(starts + band, extent)
    return int(((stops - 1) // chunk - starts // chunk + 1).sum())


def _band_front(extent: int, unit: int, chunk: int) -> list[tuple[int, int]]:
    """Band widths along one axis, multiples of *unit*, that no other width beats.

    A width is kept only when it touches fewer chunks than every narrower one.
    """
    front: list[tuple[int, int]] = []
    for multiple in range(1, _ceil_div(extent, unit) + 1):
        width = min(multiple * unit, extent)
        touched = _touched(extent, width, chunk)
        if not front or touched < front[-1][1]:
            front.append((width, touched))
    return front


def _best_band(
    shape: Sequence[int], unit: Sequence[int], chunks: Sequence[int], capacity: int
) -> tuple[tuple[int, ...], int] | None:
    """Return the band of whole units within *capacity* cells that decodes least.

    Ties go to the smaller band, then to the lower widths in axis order.
    """
    fronts = [_band_front(n, u, c) for n, u, c in zip(shape, unit, chunks, strict=True)]
    best: tuple[int, int, tuple[int, ...]] | None = None

    def walk(axis: int, widths: tuple[int, ...], cells: int, touched: int) -> None:
        nonlocal best
        if axis == len(fronts):
            key = (touched, cells, widths)
            if best is None or key < best:
                best = key
            return
        for width, axis_touched in fronts[axis]:
            if cells * width > capacity:
                break
            walk(axis + 1, (*widths, width), cells * width, touched * axis_touched)

    if capacity >= 1:
        walk(0, (), 1, 1)
    if best is None:
        return None
    return best[2], best[0]


def _scratch_candidates(extent: int, chunk: int, unit: int) -> list[int]:
    """Scratch chunk widths along one axis.

    The extent, and for the source chunk and the unit: their doublings below
    the extent, and their multiples that divide it. A divisor leaves no partial
    scratch chunk.
    """
    values = {extent}
    for base in (chunk, unit):
        width = base
        while width < extent:
            values.add(width)
            width *= 2
        values.update(m for m in range(base, extent, base) if extent % m == 0)
    return sorted(values)


def _codec_bound(name: str, nbytes: int) -> int:
    """Return the most bytes codec *name* outputs for *nbytes* of input."""
    if name == "bytes":
        return nbytes
    if name == "crc32c":
        return nbytes + _CRC32C_BYTES
    if name == "zstd":
        small = (_ZSTD_SMALL_INPUT - nbytes) >> 11 if nbytes < _ZSTD_SMALL_INPUT else 0
        return nbytes + (nbytes >> 8) + small
    if name == "blosc":
        return nbytes + _BLOSC_MAX_OVERHEAD
    raise ValueError(f"codec {name!r} has no known bound on its encoded size")


def _chain_bounds(codecs: Sequence[Mapping[str, Any]], nbytes: int) -> tuple[int, int]:
    """Return the chain's most output bytes, and every earlier codec output summed."""
    outputs: list[int] = []
    for codec in codecs:
        nbytes = _codec_bound(str(codec["name"]), nbytes)
        outputs.append(nbytes)
    if not outputs:
        raise ValueError("an empty codec chain has no encoded size")
    return outputs[-1], sum(outputs[:-1])


def _encoding(
    codecs: Sequence[Mapping[str, Any]],
    chunk_bytes: int,
    chunks: int,
    index_codecs: Sequence[Mapping[str, Any]] | None,
    after_sharding: Sequence[Mapping[str, Any]] = (),
) -> UnitEncoding:
    encoded, stages = _chain_bounds(codecs, chunk_bytes)
    index_encoded = index_stages = 0
    if index_codecs is not None:
        index_bytes = chunks * _INDEX_ENTRY_BYTES
        index_encoded, index_stages = _chain_bounds(index_codecs, index_bytes)
        index_stages += index_bytes
    growth = after = 0
    if after_sharding:
        joined = chunks * encoded + index_encoded
        final, after = _chain_bounds(after_sharding, joined)
        growth, after = final - joined, after + joined
    return UnitEncoding(
        chunks, encoded, chunk_bytes + stages, index_encoded, index_stages, growth, after
    )


def unit_encoding(layout: ResolvedArrayLayout) -> UnitEncoding:
    """Return the most bytes that encoding one stored unit of *layout* holds.

    Raises:
        ValueError: A codec of the layout has no known bound on its encoded size.
    """
    chunk_bytes = math.prod(layout.chunks) * np.dtype(layout.dtype).itemsize
    chunks = 1 if layout.shards is None else unit_count(layout.shards, layout.chunks)
    return _encoding(
        layout.codecs, chunk_bytes, chunks, layout.index_codecs, layout.codecs_after_sharding
    )


def _scratch_encoding(chunk_bytes: int) -> UnitEncoding:
    return _encoding(SCRATCH_CODECS, chunk_bytes, 1, None)


def _encoding_buffers(encoding: UnitEncoding, count: int, label: str) -> list[Buffer]:
    """Return the buffers that *count* workers hold while each encodes one unit."""
    buffers: list[Buffer] = []
    stages = encoding.chunks * encoding.chunk_stages + encoding.index_stages
    stages += encoding.after_stages
    if stages:
        buffers.append(Buffer(f"{label} codec stages", count, stages))
    if encoding.index_encoded:
        # The shard codec keeps every encoded chunk while it joins them into one object.
        buffers.append(Buffer(f"{label} encoded chunks", count, encoding.joined))
    buffers.append(Buffer(f"{label} encoded", count, encoding.encoded))
    return buffers


def _worker_buffers(
    active: int,
    unit_bytes: int,
    encoding: UnitEncoding,
    read_bytes: int,
    read_name: str,
    label: str = "target unit",
) -> list[Buffer]:
    return [
        Buffer(f"{label} copy", active, unit_bytes),
        *_encoding_buffers(encoding, active, label),
        Buffer(read_name, active, read_bytes),
    ]


def _total(buffers: Sequence[Buffer]) -> int:
    return sum(buffer.total for buffer in buffers)


@dataclass(frozen=True)
class _Candidate:
    strategy: Strategy
    band: tuple[int, ...]
    read_band: tuple[int, ...] | None
    scratch_chunks: tuple[int, ...] | None
    decodes: int
    scratch_bytes: int
    buffers: tuple[Buffer, ...]


def plan_array(
    *,
    path: str,
    shape: Sequence[int],
    itemsize: int,
    source_chunks: Sequence[int],
    unit: Sequence[int],
    encoding: UnitEncoding,
    memory_budget: int,
    workers: int,
    stored_bytes: int | None = None,
) -> ArrayPlan:
    """Choose how one array is copied within *memory_budget*, from numbers alone.

    The budget counts every buffer the workers hold together. Each worker holds
    one decoded source chunk, one target unit copy and the encoding buffers of
    one unit. A band pull adds the shared band; a two-stage copy adds its read
    or write band. The plan that moves the fewest bytes wins: decoded source
    bytes, plus the scratch bytes written and read again. Ties go to direct
    pull, then band pull.

    Args:
        path: The array path.
        shape: The array shape.
        itemsize: The bytes of one element.
        source_chunks: The stored chunk shape, inner chunks for a sharded source.
        unit: The target unit: the shard, or the chunk when unsharded.
        encoding: The encoding bytes of one target unit, from `unit_encoding`.
        memory_budget: Bytes every buffer may hold together.
        workers: Worker threads; unit ``k`` belongs to worker ``k % workers``.
        stored_bytes: Bytes of every stored source chunk, for the read estimate.

    Returns:
        The array's plan.

    Raises:
        LayoutRefusedError: No strategy fits the budget; the refusal names the bytes it needs.
        ValueError: A rank differs from the shape's, or a number is out of range.
    """
    shape = tuple(int(n) for n in shape)
    source = tuple(int(c) for c in source_chunks)
    target = tuple(int(u) for u in unit)
    if not (len(source) == len(target) == len(shape)):
        raise ValueError(f"array {path!r}: chunks {source} and unit {target} do not fit {shape}")
    if itemsize < 1 or workers < 1 or memory_budget < 1:
        raise ValueError("itemsize, workers and memory_budget must be positive")
    if any(n < 0 for n in shape) or any(c < 1 for c in (*source, *target)):
        raise ValueError(f"array {path!r}: sizes out of range")

    units = unit_count(shape, target)
    source_count = unit_count(shape, source)
    unit_bytes = math.prod(target) * itemsize
    chunk_bytes = math.prod(source) * itemsize
    active = min(workers, units)
    candidates: list[_Candidate] = []
    needs: list[int] = []

    # Direct pull: each worker holds its own decoded unit, so no shared band.
    direct = (
        Buffer("target unit decoded", active, unit_bytes),
        *_encoding_buffers(encoding, active, "target unit"),
        Buffer("source chunk decoded", active, chunk_bytes),
    )
    direct_decodes = math.prod(
        _touched(n, u, c) for n, u, c in zip(shape, target, source, strict=True)
    )
    needs.append(_total(direct))
    if _total(direct) <= memory_budget:
        candidates.append(
            _Candidate(Strategy.DIRECT_PULL, target, None, None, direct_decodes, 0, direct)
        )

    # Band pull: one shared band of whole units, the rest of the budget per worker.
    per_worker = _worker_buffers(active, unit_bytes, encoding, chunk_bytes, "source chunk decoded")
    workers_bytes = _total(per_worker)
    capacity = (memory_budget - workers_bytes) // itemsize
    found = _best_band(shape, target, source, capacity)
    smallest_band = math.prod(min(u, n) for u, n in zip(target, shape, strict=True)) * itemsize
    needs.append(workers_bytes + smallest_band)
    if found is not None:
        band, decodes = found
        buffers = (Buffer("band", 1, math.prod(band) * itemsize), *per_worker)
        candidates.append(_Candidate(Strategy.BAND_PULL, band, None, None, decodes, 0, buffers))

    two_stage, two_stage_need = _plan_two_stage(
        shape, itemsize, source, target, encoding, memory_budget, workers, units
    )
    if two_stage_need is not None:
        needs.append(two_stage_need)
    if two_stage is not None:
        candidates.append(two_stage)

    if not candidates:
        raise LayoutRefusedError(
            [
                LayoutRefusal(
                    path,
                    Message(
                        "Array {array_path!r} needs at least {needed} bytes of buffers with "
                        "{workers} workers; {memory_budget} is {budget}.",
                        array_path=path,
                        needed=min(needs),
                        workers=workers,
                        memory_budget=Param("memory_budget"),
                        budget=memory_budget,
                    ),
                )
            ]
        )

    order = [Strategy.DIRECT_PULL, Strategy.BAND_PULL, Strategy.TWO_STAGE]
    chosen = min(
        candidates,
        key=lambda c: (c.decodes * chunk_bytes + 2 * c.scratch_bytes, order.index(c.strategy)),
    )
    return ArrayPlan(
        path=path,
        strategy=chosen.strategy,
        workers=workers,
        unit=target,
        unit_count=units,
        band=chosen.band,
        read_band=chosen.read_band,
        scratch_chunks=chosen.scratch_chunks,
        source_chunk_count=source_count,
        decodes=chosen.decodes,
        decoded_bytes=chosen.decodes * chunk_bytes,
        bytes_read=(
            None
            if stored_bytes is None or not source_count
            else chosen.decodes * stored_bytes // source_count
        ),
        scratch_bytes=chosen.scratch_bytes,
        buffers=chosen.buffers,
    )


def _plan_two_stage(
    shape: tuple[int, ...],
    itemsize: int,
    source: tuple[int, ...],
    target: tuple[int, ...],
    encoding: UnitEncoding,
    memory_budget: int,
    workers: int,
    units: int,
) -> tuple[_Candidate | None, int | None]:
    """Plan the scratch copy, or return ``None``, with the least peak any scratch plan needs.

    Along each axis the read band is a multiple of the source chunk and the
    write band a multiple of the unit. The scratch chunk divides both, unless a
    band spans the axis. Each scratch chunk is then written once, by one
    worker, and read once; each source chunk is decoded once. Among the plans that fit,
    the fewest scratch bytes win, then the largest scratch chunk, then the lower peak.
    """
    if not shape or 0 in shape:
        return None, None
    per_axis: list[list[tuple[int, int, int]]] = []
    for n, c, u in zip(shape, source, target, strict=True):
        per_axis.append(
            [
                (i, min(math.lcm(c, i), n), min(math.lcm(u, i), n))
                for i in _scratch_candidates(n, c, u)
            ]
        )
    unit_bytes = math.prod(target) * itemsize
    chunk_bytes = math.prod(source) * itemsize
    best: tuple[tuple[int, int, int, tuple[int, ...]], _Candidate] | None = None
    least: int | None = None
    for combo in itertools.product(*per_axis):
        scratch = tuple(entry[0] for entry in combo)
        read = tuple(entry[1] for entry in combo)
        write = tuple(entry[2] for entry in combo)
        scratch_bytes_one = math.prod(scratch) * itemsize
        scratch_count = unit_count(shape, scratch)
        stage_one = (
            Buffer("stage one read band", 1, math.prod(read) * itemsize),
            *_worker_buffers(
                min(workers, scratch_count),
                scratch_bytes_one,
                _scratch_encoding(scratch_bytes_one),
                chunk_bytes,
                "source chunk decoded",
                "scratch chunk",
            ),
        )
        stage_two = (
            Buffer("stage two write band", 1, math.prod(write) * itemsize),
            *_worker_buffers(
                min(workers, units),
                unit_bytes,
                encoding,
                scratch_bytes_one,
                "scratch chunk decoded",
            ),
        )
        peak_buffers = stage_one if _total(stage_one) >= _total(stage_two) else stage_two
        peak = _total(peak_buffers)
        least = peak if least is None else min(least, peak)
        if peak > memory_budget:
            continue
        # Least scratch bytes first: a partial scratch chunk is stored whole.
        scratch_bytes = scratch_count * scratch_bytes_one
        key = (scratch_bytes, -math.prod(scratch), peak, scratch)
        if best is None or key < best[0]:
            candidate = _Candidate(
                Strategy.TWO_STAGE,
                write,
                read,
                scratch,
                unit_count(shape, source),
                scratch_bytes,
                peak_buffers,
            )
            best = (key, candidate)
    return (None if best is None else best[1]), least


def plan_rechunk(
    layout: ResolvedLayout,
    arrays: Iterable[ArrayDescription],
    *,
    memory_budget: int,
    workers: int,
) -> RechunkPlan:
    """Plan the copy of every array of *layout* from its source description.

    Arrays are copied one after another, and every buffer of an array's
    workers counts against the one *memory_budget*.

    Args:
        layout: The resolved target layout.
        arrays: The source arrays, one per array of *layout*.
        memory_budget: Bytes every buffer of an array may hold together.
        workers: Worker threads; target unit ``k`` of an array belongs to worker ``k % workers``.

    Returns:
        The plan, arrays in the layout's order.

    Raises:
        ConfigurationError: *memory_budget* or *workers* is below 1.
        LayoutRefusedError: An array fits no strategy; the error lists every such array.
        ValueError: The sources do not match the layout's arrays and shapes, or a
            codec has no known bound on its encoded size.
    """
    if not _is_int(workers) or workers < 1:
        raise ConfigurationError(
            Message(
                "{workers} must be at least 1, got {value!r}.",
                workers=Param("workers"),
                value=workers,
            )
        )
    if not _is_int(memory_budget) or memory_budget < 1:
        raise ConfigurationError(
            Message(
                "{memory_budget} must be a positive number of bytes, got {value!r}.",
                memory_budget=Param("memory_budget"),
                value=memory_budget,
            )
        )
    sources = {array.path: array for array in arrays}
    expected = [target.path for target in layout.arrays]
    if sorted(sources) != sorted(expected):
        raise ValueError(f"sources {sorted(sources)} do not match the layout's arrays {expected}")
    plans: list[ArrayPlan] = []
    refusals: list[LayoutRefusal] = []
    for target in layout.arrays:
        source = sources[target.path]
        if source.shape != target.shape:
            raise ValueError(
                f"array {target.path!r}: source shape {source.shape} is not the layout's {target.shape}"
            )
        try:
            plans.append(
                plan_array(
                    path=target.path,
                    shape=target.shape,
                    itemsize=np.dtype(target.dtype).itemsize,
                    source_chunks=source.chunks,
                    unit=target.unit,
                    encoding=unit_encoding(target),
                    memory_budget=memory_budget,
                    workers=workers,
                    stored_bytes=source.stored_bytes,
                )
            )
        except LayoutRefusedError as exc:
            refusals.extend(exc.refusals)
    if refusals:
        raise LayoutRefusedError(refusals)
    return RechunkPlan(
        layout=layout, memory_budget=memory_budget, workers=workers, arrays=tuple(plans)
    )
