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

"""Tests of the layout profile, its resolution and the copy planner.

This is a new module because `core/zarr/layout.py` is a new pure module and no
existing test module covers N-dimensional layouts; `test_zarr_planning.py`
covers slot windows only. Only the encoding-bound tests touch zarr stores.
"""

from __future__ import annotations

import dataclasses
import itertools
import math
import random
import re
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import zarr
from zarr.registry import get_codec_class

from firecube.core.errors import ConfigurationError
from firecube.core.zarr.layout import (
    FULL_EXTENT,
    STORED,
    ArrayDescription,
    ArrayLayout,
    DtypeCodecs,
    Hours,
    KeyEncoding,
    LayoutProfile,
    LayoutRefusedError,
    LayoutRule,
    ResolvedArrayLayout,
    ResolvedLayout,
    Strategy,
    _check_codecs_after_sharding,
    plan_array,
    plan_rechunk,
    region_units,
    resolve_layout,
    unit_count,
    unit_encoding,
    unit_region,
    worker_of,
    worker_units,
)

pytestmark = pytest.mark.contract

GIB = 2**30
BYTES = {"name": "bytes", "configuration": {"endian": "little"}}
CRC = {"name": "crc32c", "configuration": {}}


def _array(**changes: Any) -> ArrayDescription:
    fields: dict[str, Any] = {
        "path": "a",
        "shape": (8,),
        "dtype": "<f4",
        "dimension_names": ("x",),
        "chunks": (2,),
        "codecs": (BYTES,),
    }
    return ArrayDescription(**{**fields, **changes})


def _profile(layout: ArrayLayout, name: str = "p") -> LayoutProfile:
    return LayoutProfile(name, (LayoutRule(layout, array="*"),))


def _resolve(layout: ArrayLayout, *arrays: ArrayDescription, **kwargs: Any) -> ResolvedLayout:
    return resolve_layout(_profile(layout), arrays or [_array()], **kwargs)


def _resolved_array(
    shape: tuple[int, ...],
    dtype: str,
    chunks: tuple[int, ...],
    shards: tuple[int, ...] | None,
    codecs: tuple[dict[str, Any], ...] = (BYTES,),
) -> ResolvedArrayLayout:
    names = tuple(f"d{i}" for i in range(len(shape)))
    layout = ArrayLayout(
        dict(zip(names, chunks, strict=True)),
        None if shards is None else dict(zip(names, shards, strict=True)),
        codecs=(DtypeCodecs("*", codecs),),
    )
    source = _array(shape=shape, dtype=dtype, dimension_names=names, chunks=chunks)
    return _resolve(layout, source).arrays[0]


def _refused(layout: ArrayLayout, *arrays: ArrayDescription, **kwargs: Any) -> LayoutRefusedError:
    with pytest.raises(LayoutRefusedError) as caught:
        _resolve(layout, *arrays, **kwargs)
    assert isinstance(caught.value, ConfigurationError)
    return caught.value


# --- resolution ----------------------------------------------------------------


def test_declared_sizes_are_not_clipped_to_the_extent() -> None:
    array = _array(shape=(1800,), chunks=(100,))
    layout = ArrayLayout({"x": 4096}, {"x": 8192})
    resolved = _resolve(layout, array).arrays[0]
    assert (resolved.chunks, resolved.shards) == ((4096,), (8192,))


def test_full_extent_takes_the_extent_of_each_array() -> None:
    layout = ArrayLayout({"x": FULL_EXTENT})
    sizes = [_resolve(layout, _array(shape=(n,))).arrays[0].chunks for n in (1800, 7)]
    assert sizes == [(1800,), (7,)]


def test_stored_layout_is_kept_for_an_unnamed_sharded_array() -> None:
    stored = _array(shape=(7,), dimension_names=None, chunks=(3,), shards=(6,))
    resolved = _resolve(ArrayLayout(STORED, STORED), stored).arrays[0]
    assert (resolved.chunks, resolved.shards, resolved.dimension_names) == ((3,), (6,), None)
    assert resolved.unit == (6,)


@pytest.mark.parametrize(
    ("dtype", "expected"),
    [
        ("|u1", ["bytes"]),
        ("<u2", ["bytes", "crc32c"]),
        ("<i4", ["bytes", "crc32c"]),
        ("<f4", ["bytes", "zstd"]),
        ("<M8[ns]", ["bytes", "blosc"]),
    ],
)
def test_codecs_follow_the_first_entry_matching_the_dtype(dtype: str, expected: list[str]) -> None:
    entries = (
        DtypeCodecs("uint8", (BYTES,)),
        DtypeCodecs("*int*", (BYTES, CRC)),
        DtypeCodecs("float*", (BYTES, {"name": "zstd", "configuration": {"level": 1}})),
        DtypeCodecs("datetime64*", (BYTES, {"name": "blosc", "configuration": {}})),
    )
    resolved = _resolve(ArrayLayout({"x": 2}, codecs=entries), _array(dtype=dtype)).arrays[0]
    assert [codec["name"] for codec in resolved.codecs] == expected


@pytest.mark.parametrize(
    ("narrow", "wide", "arrays", "expected"),
    [
        pytest.param(
            {"array": "grid/*"},
            {"array": "*"},
            [_array(path="grid/a"), _array(path="other")],
            {"grid/a": (2,), "other": (4,)},
            id="array-selectors",
        ),
        pytest.param(
            {"dims": ("x",)},
            {"dims": ("*",)},
            [_array(path="a")],
            {"a": (2,)},
            id="dimension-selectors",
        ),
    ],
)
def test_first_matching_rule_wins_and_an_unselected_array_refuses(
    narrow: dict[str, Any],
    wide: dict[str, Any],
    arrays: list[ArrayDescription],
    expected: dict[str, tuple[int, ...]],
) -> None:
    first = LayoutRule(ArrayLayout({"x": 2}), **narrow)
    second = LayoutRule(ArrayLayout({"x": 4}), **wide)
    profile = LayoutProfile("p", (first, second))
    chunks = {a.path: a.chunks for a in resolve_layout(profile, arrays).arrays}
    assert chunks == expected
    with pytest.raises(LayoutRefusedError, match="No rule of profile 'p' selects array 'u'"):
        resolve_layout(LayoutProfile("p", (first,)), [_array(path="u", dimension_names=("z",))])


def test_refusals_of_every_array_are_listed_together() -> None:
    layout = ArrayLayout({"x": 4}, {"x": 6})
    error = _refused(layout, _array(path="a"), _array(path="b"))
    assert [refusal.path for refusal in error.refusals] == ["a", "b"]


_NO_ENDIAN = DtypeCodecs("*", ({"name": "bytes", "configuration": {"endian": None}},))
# fmt: off
_REFUSALS: list[tuple[str, ArrayLayout, dict[str, Any], dict[str, Any], str]] = [
    ("named shard", ArrayLayout({"x": 4}, {"x": 6}), {}, {}, "x: shard=6, chunk=4"),
    ("unnamed shard", ArrayLayout(STORED, STORED), {"dimension_names": None, "shape": (7,), "chunks": (3,), "shards": (5,)}, {}, "axis 0: shard=5, chunk=3"),
    ("unnamed array (guard)", ArrayLayout({"x": 2}), {"dimension_names": None}, {}, "has no dimension names"),
    ("sharded scalar (guard)", ArrayLayout(STORED, STORED), {"dimension_names": None, "shape": (), "chunks": (), "shards": ()}, {}, "is a scalar; it takes no shards"),
    ("hours undescribed", ArrayLayout({"x": Hours(1)}), {}, {}, "need a regular, described time axis"),
    ("hours irregular", ArrayLayout({"x": Hours(1)}), {}, {"time_steps": {"y": 3600}}, "need a regular, described time axis"),
    ("hours fraction", ArrayLayout({"x": Hours(1)}), {}, {"time_steps": {"x": 7200}}, "not a whole number of 7200 s steps"),
    ("v2 shards", ArrayLayout({"x": 2}, {"x": 4}, zarr_format=2), {}, {}, "it is sharded"),
    ("v2 default keys", ArrayLayout({"x": 2}, chunk_key_encoding=KeyEncoding(), zarr_format=2), {}, {}, "chunk_key_encoding"),
    ("object dtype", ArrayLayout({"x": 2}), {"dtype": "|O"}, {}, "admits numeric, datetime and fixed-width string dtypes only"),
    ("void dtype", ArrayLayout({"x": 2}), {"dtype": "|V8"}, {}, "admits numeric, datetime and fixed-width string dtypes only"),
    ("string without a codecs entry", ArrayLayout({"x": 2}, codecs=(DtypeCodecs("float*", (BYTES,)),)), {"dtype": "<U64"}, {}, "matches dtype <U64"),
    ("float128", ArrayLayout({"x": 2}), {"dtype": "<f16"}, {}, "installed Zarr cannot store"),
    ("gzip", ArrayLayout(STORED, codecs=(DtypeCodecs("*", ({"name": "gzip"},)),)), {}, {}, "gzip are outside bytes, zstd, blosc and crc32c"),
    ("no leading bytes", ArrayLayout(STORED, codecs=(DtypeCodecs("*", ({"name": "zstd"}, BYTES)),)), {}, {}, "must start with one bytes codec"),
    ("two bytes", ArrayLayout(STORED, codecs=(DtypeCodecs("*", (BYTES, BYTES)),)), {}, {}, "must start with one bytes codec"),
    ("endian none", ArrayLayout(STORED, codecs=(_NO_ENDIAN,)), {}, {}, "bytes needs an endian"),
]
# fmt: on


@pytest.mark.parametrize(
    ("layout", "source", "kwargs", "fragment"),
    [pytest.param(*row[1:], id=row[0]) for row in _REFUSALS],
)
def test_resolution_refuses_with_a_structured_error(
    layout: ArrayLayout, source: dict[str, Any], kwargs: dict[str, Any], fragment: str
) -> None:
    error = _refused(layout, _array(**source), **kwargs)
    assert [refusal.path for refusal in error.refusals] == ["a"]
    assert fragment in str(error)


@pytest.mark.parametrize("dtype", ["<U64", "S6"])
def test_fixed_width_strings_resolve_to_a_dtype_numpy_reads_back(dtype: str) -> None:
    """A resolved string layout names its dtype in a spelling `np.dtype` reads back, width included."""
    layout = ArrayLayout({"x": 4}, codecs=(DtypeCodecs("*", (BYTES,)),))
    resolved = _resolve(layout, _array(dtype=dtype)).arrays[0]
    assert np.dtype(resolved.dtype) == np.dtype(dtype)


def test_a_scalar_takes_no_sizes_from_a_chunks_map_or_a_shards_map() -> None:
    """A shape () array resolves to chunks () and no shards under a chunks map and a shards map."""
    scalar = _array(path="spatial_ref", shape=(), dimension_names=None, chunks=())
    resolved = _resolve(ArrayLayout({"x": 4}, {"x": 8}), _array(shape=(16,)), scalar).arrays
    assert [(r.path, r.chunks, r.shards) for r in resolved] == [
        ("a", (4,), (8,)),
        ("spatial_ref", (), None),
    ]


def test_bytes_without_endian_resolves_for_a_single_byte_dtype() -> None:
    layout = ArrayLayout({"x": 2}, codecs=(_NO_ENDIAN,))
    assert _resolve(layout, _array(dtype="|u1")).arrays[0].dtype == "uint8"


# --- digests and immutability -----------------------------------------------------


def test_recipe_and_resolved_digests_ignore_key_and_array_order() -> None:
    config = {"level": 1, "checksum": False}
    one = ArrayLayout(
        {"x": 2, "y": 3},
        codecs=(DtypeCodecs("*", (BYTES, {"name": "zstd", "configuration": config})),),
    )
    two = ArrayLayout(
        {"y": 3, "x": 2},
        codecs=(
            DtypeCodecs(
                "*", (BYTES, {"configuration": dict(reversed(config.items())), "name": "zstd"})
            ),
        ),
    )
    assert _profile(one).digest == _profile(two).digest
    a = _array(path="a", shape=(4, 6), dimension_names=("x", "y"), chunks=(2, 3))
    b = dataclasses.replace(a, path="b")
    assert _resolve(one, a, b).digest == _resolve(one, b, a).digest


def test_resolved_digest_changes_with_every_resolved_field() -> None:
    base = _resolved_array((8,), "float32", (2,), (4,))
    plain = ResolvedLayout("p", "sha256:0", (base,))
    variants = {
        "path": {"path": "b"},
        "shape": {"shape": (9,)},
        "dtype": {"dtype": "int32"},
        "dimension_names": {"dimension_names": ("y",)},
        "chunks": {"chunks": (1,)},
        "shards": {"shards": (8,)},
        "codecs": {"codecs": (BYTES, CRC)},
        "index_codecs": {"index_codecs": (BYTES,)},
        "codecs_after_sharding": {"codecs_after_sharding": (CRC,)},
        "chunk_key_encoding": {"chunk_key_encoding": KeyEncoding("default", ".")},
        "zarr_format": {"zarr_format": 2},
    }
    digests = {
        field: ResolvedLayout("p", "sha256:0", (dataclasses.replace(base, **change),)).digest
        for field, change in variants.items()
    }
    assert plain.digest not in digests.values()
    assert len(set(digests.values())) == len(variants)


def test_codecs_after_sharding_without_shards_are_refused_by_both_layout_types() -> None:
    with pytest.raises(ValueError, match="codecs follow sharding, but it has no shards"):
        _array(codecs_after_sharding=(CRC,))
    unsharded = _resolved_array((8,), "float32", (2,), None)
    with pytest.raises(ValueError, match="codecs follow sharding, but it has no shards"):
        dataclasses.replace(unsharded, codecs_after_sharding=(CRC,))


@pytest.mark.parametrize(
    ("codec", "refused"),
    [
        ({"name": "zstd", "configuration": {"level": 1}}, False),
        ({"name": "blosc", "configuration": {}}, False),
        (CRC, False),
        ({"name": "gzip", "configuration": {"level": 1}}, True),
        (BYTES, True),
    ],
    ids=["zstd", "blosc", "crc32c", "gzip", "bytes"],
)
def test_only_zstd_blosc_and_crc32c_may_follow_sharding(
    codec: dict[str, Any], refused: bool
) -> None:
    message = _check_codecs_after_sharding("a", (codec,), np.dtype("float32"))
    assert (message is not None) is refused
    if message is not None:
        assert f"codecs {codec['name']} after sharding_indexed are outside zstd" in message


def test_hours_and_step_recipes_differ_in_recipe_digest_but_share_the_resolved_digest() -> None:
    steps = {"time_steps": {"x": 3600}}
    hours = _profile(ArrayLayout({"x": Hours(2)}), "by-hours")
    count = _profile(ArrayLayout({"x": 2}), "by-steps")
    assert hours.digest != count.digest
    first = resolve_layout(hours, [_array()], **steps)
    second = resolve_layout(count, [_array()], **steps)
    assert first.arrays[0].chunks == (2,)
    assert first.digest == second.digest


def test_mutating_serialized_or_input_codec_trees_changes_neither_record_nor_digest() -> None:
    config = {"endian": "little"}
    entry = DtypeCodecs("*", ({"name": "bytes", "configuration": config},))
    profile = _profile(ArrayLayout({"x": 2}, codecs=(entry,)))
    digest, recipe = profile.digest, profile.to_json()
    config["endian"] = "big"
    exported = profile.to_json()
    exported["rules"][0]["layout"]["codecs"][0]["codecs"][0]["configuration"]["endian"] = "big"
    assert profile.digest == digest
    assert profile.to_json() == recipe
    resolved = resolve_layout(profile, [_array()])
    before = resolved.digest
    resolved.to_json()["arrays"][0]["codecs"][0]["configuration"]["endian"] = "big"
    assert resolved.digest == before


def test_resolved_codec_configuration_is_read_only() -> None:
    resolved = _resolved_array((8,), "float32", (2,), (4,))
    with pytest.raises(TypeError):
        resolved.codecs[0]["configuration"]["endian"] = "big"  # type: ignore[index]
    with pytest.raises(TypeError):
        resolved.index_codecs[0]["configuration"]["endian"] = "big"  # type: ignore[index,union-attr]


# --- units and workers ------------------------------------------------------------


def test_a_unit_is_the_shard_when_shards_exist_and_the_chunk_otherwise() -> None:
    assert _resolved_array((8,), "float32", (2,), (4,)).unit == (4,)
    assert _resolved_array((8,), "float32", (2,), None).unit == (2,)


@pytest.mark.parametrize("workers", [1, 3, 4, 16, 40])
def test_each_unit_has_one_worker_and_every_unit_has_one(workers: int) -> None:
    count = 23
    owned = [list(worker_units(count, workers, w)) for w in range(workers)]
    assert sorted(itertools.chain.from_iterable(owned)) == list(range(count))
    assert all(worker_of(k, workers) == w for w, units in enumerate(owned) for k in units)


def test_units_go_to_workers_round_robin() -> None:
    assert [list(worker_units(7, 3, w)) for w in range(3)] == [[0, 3, 6], [1, 4], [2, 5]]
    assert [worker_of(k, 4) for k in range(6)] == [0, 1, 2, 3, 0, 1]


def test_unit_regions_cover_each_cell_exactly_once_in_c_order(subtests: pytest.Subtests) -> None:
    rng = random.Random(24)
    for _ in range(25):
        rank = rng.randint(1, 3)
        shape = tuple(rng.randint(1, 7) for _ in range(rank))
        unit = tuple(rng.randint(1, 5) for _ in range(rank))
        owner = {
            cell: tuple(c // u for c, u in zip(cell, unit, strict=True))
            for cell in itertools.product(*(range(n) for n in shape))
        }
        grid = sorted(set(owner.values()))
        with subtests.test(msg=f"unit count shape={shape} unit={unit}"):
            assert unit_count(shape, unit) == len(grid)
        for index, coords in enumerate(grid):
            with subtests.test(msg=f"region shape={shape} unit={unit} index={index}"):
                region = unit_region(shape, unit, index)
                cells = {
                    cell
                    for cell in owner
                    if all(lo <= c < hi for c, (lo, hi) in zip(cell, region, strict=True))
                }
                assert cells == {cell for cell, o in owner.items() if o == coords}
        with subtests.test(msg=f"full region shape={shape} unit={unit}"):
            full = tuple((0, n) for n in shape)
            assert region_units(shape, unit, full) == tuple(range(len(grid)))
    with pytest.raises(IndexError):
        unit_region((4,), (2,), 2)


# --- planner ----------------------------------------------------------------------


def _e3(source: tuple[int, ...], unit: tuple[int, ...], budget: int):
    encoding = unit_encoding(_resolved_array((720, 1800, 3600), "float32", unit, None))
    return plan_array(
        path="a", shape=(720, 1800, 3600), itemsize=4, source_chunks=source, unit=unit,
        encoding=encoding, memory_budget=budget, workers=4,
    )  # fmt: skip


@pytest.mark.parametrize(
    ("source", "unit", "budget", "strategy", "scratch_bytes"),
    [
        ((1, 1800, 3600), (720, 90, 90), 8 * GIB, Strategy.BAND_PULL, 0),
        ((1, 1800, 3600), (720, 90, 90), 2 * GIB, Strategy.TWO_STAGE, 18662400000),
        ((720, 90, 90), (1, 1800, 3600), 8 * GIB, Strategy.BAND_PULL, 0),
        ((720, 90, 90), (1, 1800, 3600), 2 * GIB, Strategy.TWO_STAGE, 18662400000),
    ],
    ids=["forward-8GiB", "forward-2GiB", "reverse-8GiB", "reverse-2GiB"],
)
def test_strategy_at_the_e3_geometries_follows_the_memory_budget(
    source: tuple[int, ...],
    unit: tuple[int, ...],
    budget: int,
    strategy: Strategy,
    scratch_bytes: int,
) -> None:
    plan = _e3(source, unit, budget)
    assert plan.strategy is strategy
    assert plan.amplification == (3.0 if strategy is Strategy.BAND_PULL else 1.0)
    assert plan.scratch_bytes == scratch_bytes
    assert plan.expected_rss <= budget


def test_a_tie_between_strategies_goes_to_direct_pull() -> None:
    encoding = unit_encoding(_resolved_array((8, 8), "uint8", (4, 4), None))
    plan = plan_array(
        path="a", shape=(8, 8), itemsize=1, source_chunks=(4, 4), unit=(4, 4),
        encoding=encoding, memory_budget=10**6, workers=2,
    )  # fmt: skip
    assert (plan.strategy, plan.decodes, plan.unit_count) == (Strategy.DIRECT_PULL, 4, 4)


_GEOMETRIES = [  # shape, source chunks, unit, itemsize, (band, decodes) at 10**7 bytes, 1 worker
    ((64, 64), (8, 64), (16, 16), 4, None),
    ((90, 50), (9, 50), (30, 10), 2, None),
    # Uneven edge. The 16 units of 64 end at 1024, so a band of every unit clamps to the extent
    # 1000. One band of 1000 bytes fits the budget and decodes each of the 1000 / 100 = 10 source
    # chunks once. A direct pull decodes at least one chunk per unit, so at least 16 > 10.
    ((1000,), (100,), (64,), 1, ((1000,), 10)),
]


@pytest.mark.parametrize(("shape", "source", "unit", "itemsize", "edge"), _GEOMETRIES)
def test_accepted_plans_fit_the_budget_and_a_refusal_states_a_sufficient_need(
    subtests: pytest.Subtests,
    shape: tuple[int, ...],
    source: tuple[int, ...],
    unit: tuple[int, ...],
    itemsize: int,
    edge: tuple[tuple[int, ...], int] | None,
) -> None:
    resolved = _resolved_array(shape, f"uint{8 * itemsize}", unit, None)
    encoding = unit_encoding(resolved)

    def plan(budget: int, workers: int):
        return plan_array(
            path="a", shape=shape, itemsize=itemsize, source_chunks=source, unit=unit,
            encoding=encoding, memory_budget=budget, workers=workers,
        )  # fmt: skip

    outcomes = []
    for workers, budget in itertools.product((1, 4), (1, 500, 2000, 8000, 20000, 10**5, 10**7)):
        with subtests.test(msg=f"workers={workers} budget={budget}"):
            try:
                accepted = plan(budget, workers)
            except LayoutRefusedError as error:
                message = str(error)
                needed = int(re.search(r"needs at least (\d+) bytes", message)[1])  # type: ignore[index]
                assert needed > budget
                assert f"memory_budget is {budget}" in message
                assert plan(needed, workers).expected_rss <= needed
                outcomes.append("refused")
            else:
                assert accepted.expected_rss <= budget
                outcomes.append("accepted")
    assert {"refused", "accepted"} <= set(outcomes)
    if edge is not None:
        chosen = plan(10**7, 1)
        assert (chosen.band, chosen.decodes) == edge


def test_a_budget_below_the_encoded_shard_is_refused_with_the_bytes_needed() -> None:
    encoding = unit_encoding(_resolved_array((4096,), "uint8", (1,), (4096,)))
    with pytest.raises(LayoutRefusedError) as caught:
        plan_array(
            path="a", shape=(4096,), itemsize=1, source_chunks=(4096,), unit=(4096,),
            encoding=encoding, memory_budget=12288, workers=1,
        )  # fmt: skip
    assert str(caught.value) == (
        "Array 'a' needs at least 282632 bytes of buffers with 1 workers; memory_budget is 12288."
    )


def test_one_int32_with_a_checksum_needs_more_than_its_raw_bytes() -> None:
    encoding = unit_encoding(_resolved_array((1,), "int32", (1,), None, (BYTES, CRC)))
    with pytest.raises(LayoutRefusedError, match=r"needs at least 24 bytes .* is 12"):
        plan_array(
            path="a", shape=(1,), itemsize=4, source_chunks=(1,), unit=(1,),
            encoding=encoding, memory_budget=12, workers=1,
        )  # fmt: skip


def test_plan_array_requires_the_unit_encoding() -> None:
    with pytest.raises(TypeError):
        plan_array(  # type: ignore[call-arg]
            path="a", shape=(8,), itemsize=1, source_chunks=(2,), unit=(2,),
            memory_budget=10**6, workers=1,
        )  # fmt: skip


def test_plan_rechunk_gives_each_array_its_unit_and_the_worker_count() -> None:
    layout = _resolve(ArrayLayout({"x": 2}, {"x": 4}), _array(shape=(10,)))
    plan = plan_rechunk(layout, [_array(shape=(10,))], memory_budget=10**6, workers=4)
    only = plan.arrays[0]
    assert (only.unit, only.unit_count, only.workers) == ((4,), 3, 4)
    # Hand count, float32 shape (10,), chunks (2,), shards (4,); chunk codec bytes only, shard
    # index codecs bytes + crc32c. Units cover [0,4) [4,8) [8,10), so 3 are
    # active workers. Source chunks of 2 touch 2 + 2 + 1 = 5 decodes of 8 bytes: 40 bytes.
    assert only.decoded_bytes == 5 * 8 == 40
    # Per active worker: target unit 4 * 4 = 16. Chunk stages 8 and index stages 32 + 32 = 64 for
    # 2 chunks: 2 * 8 + 64 = 80. Encoded shard 2 * 8 + (32 + 4) = 52, held twice (chunks and
    # joined). Source chunk 8. Sum 16 + 80 + 52 + 52 + 8 = 208, times 3 workers = 624.
    assert only.expected_rss == 3 * 208 == 624
    assert {buffer.count for buffer in only.buffers} == {3}
    tight = "Array 'a' needs at least 624 bytes of buffers with 4 workers; memory_budget is 600."
    with pytest.raises(LayoutRefusedError) as caught:
        plan_rechunk(layout, [_array(shape=(10,))], memory_budget=600, workers=4)
    assert str(caught.value) == tight
    with pytest.raises(ConfigurationError):
        plan_rechunk(layout, [_array(shape=(10,))], memory_budget=10**6, workers=0)


def test_a_codec_after_sharding_is_counted_on_the_joined_shard() -> None:
    stored = _array(
        shape=(8, 8), dimension_names=("x", "y"), chunks=(2, 2), shards=(4, 4),
        codecs_after_sharding=(CRC,),
    )  # fmt: skip
    layout = _resolve(ArrayLayout(STORED, STORED), stored)
    assert layout.arrays[0].codecs_after_sharding == (CRC,)
    # Hand count, float32 chunks (2, 2) in shards (4, 4): a chunk is 4 * 4 = 16 bytes, a shard
    # holds 4 chunks, the index is 4 entries of 16 bytes and a 4 byte crc32c: 68. The joined shard
    # is 4 * 16 + 68 = 132 and the crc32c after it adds 4: 136.
    encoding = unit_encoding(layout.arrays[0])
    assert (encoding.joined, encoding.after_growth, encoding.encoded) == (132, 4, 136)
    # Per worker: target unit 64. Chunk stages 4 * 16 = 64; index stages 64 + 64 = 128. The codec
    # after the shards holds the joined shard, 132; the shard codec holds its encoded chunks, 132;
    # the encoded unit is 136. Source chunk 16. Sum 64 + 192 + 132 + 132 + 136 + 16 = 672.
    plan = plan_rechunk(layout, [stored], memory_budget=10**6, workers=1)
    assert plan.arrays[0].expected_rss == 672


# --- encoding bound against real zarr objects -----------------------------------


def _largest_object(tmp_path: Path, resolved: ResolvedArrayLayout, data: np.ndarray) -> int:
    chain = [get_codec_class(c["name"]).from_dict(c) for c in resolved.to_json()["codecs"]]
    serializer: Any = chain[0]
    compressors: Any = chain[1:] or None
    array = zarr.create_array(
        store=tmp_path / "store", shape=resolved.shape, chunks=resolved.chunks, shards=resolved.shards,
        dtype=resolved.dtype, serializer=serializer, compressors=compressors, fill_value=0,
        zarr_format=3,
    )  # fmt: skip
    array[...] = data
    files = [p for p in (tmp_path / "store").rglob("*") if p.is_file() and p.name != "zarr.json"]
    return max(p.stat().st_size for p in files)


@pytest.mark.parametrize(
    ("shape", "dtype", "chunks", "shards", "codecs", "size"),
    [
        ((4096,), "uint8", (1,), (4096,), (BYTES,), 69636),
        ((1,), "int32", (1,), None, (BYTES, CRC), 8),
        ((1,), "int32", (1,), None, (BYTES, *[CRC] * 16), 68),
    ],
    ids=["shard-of-4096-chunks", "one-int32-crc32c", "sixteen-crc32c"],
)
def test_encoded_bound_equals_the_object_zarr_writes_without_compression(
    tmp_path: Path, shape: Any, dtype: str, chunks: Any, shards: Any, codecs: Any, size: int
) -> None:
    resolved = _resolved_array(shape, dtype, chunks, shards, codecs)
    data = np.random.default_rng(1).integers(1, 200, size=shape).astype(dtype)
    assert _largest_object(tmp_path, resolved, data) == size
    assert unit_encoding(resolved).encoded == size


_ZSTD = {"name": "zstd", "configuration": {"level": 1}}
_BLOSC = {"name": "blosc", "configuration": {}}


@pytest.mark.parametrize(
    ("shape", "dtype", "chunks", "shards", "codecs"),
    [
        ((64,), "uint8", (64,), None, (BYTES, _ZSTD)),
        ((4096,), "uint8", (256,), (4096,), (BYTES, _ZSTD)),
        ((1000,), "int32", (100,), None, (BYTES, _BLOSC)),
        ((64, 64), "float32", (8, 8), (32, 32), (BYTES, _BLOSC, CRC)),
        ((300,), "uint8", (150,), (300,), (BYTES, _ZSTD, CRC)),
    ],
    ids=["zstd", "zstd-shard", "blosc", "blosc-crc32c-shard", "zstd-crc32c-shard"],
)
def test_no_stored_object_of_incompressible_data_exceeds_the_encoded_bound(
    tmp_path: Path, shape: Any, dtype: str, chunks: Any, shards: Any, codecs: Any
) -> None:
    resolved = _resolved_array(shape, dtype, chunks, shards, codecs)
    raw = np.random.default_rng(2).integers(
        0, 256, size=math.prod(shape) * np.dtype(dtype).itemsize, dtype=np.uint8
    )
    data = raw.view(dtype).reshape(shape)
    assert _largest_object(tmp_path, resolved, data) <= unit_encoding(resolved).encoded
