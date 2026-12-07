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

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pytest
import zarr
from click.testing import CliRunner
from zarr.codecs import BytesCodec

import firecube.core.zarr.strict_compare as strict_module
from firecube.cli.main import cli
from firecube.core.config import StorageConfig
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.plugin_sdk import (
    ConfigurationError,
    StoredLayout,
    StrictDifferenceKind,
    compare_zarr_stores,
    strict_compare_zarr_stores,
)

pytestmark = pytest.mark.unit


def _make_store(
    path: Path,
    *,
    shape: tuple[int, ...] = (4, 4),
    dtype: str = "float32",
    chunks: tuple[int, ...] = (2, 2),
    values: np.ndarray | None = None,
) -> Path:
    root = zarr.open_group(store=str(path), mode="w", zarr_format=3)
    arr = root.create_array(
        "data",
        shape=shape,
        dtype=dtype,
        chunks=chunks,
    )
    arr[...] = (
        np.arange(np.prod(shape), dtype=np.dtype(dtype)).reshape(shape)
        if values is None
        else values
    )
    return path


def _compare(a: Path, b: Path):
    return compare_zarr_stores(
        a.as_uri(),
        b.as_uri(),
        storage_type="local",
        storage_driver="fsspec",
    )


def test_content_difference_classified_correctly(tmp_path: Path) -> None:
    a = _make_store(tmp_path / "a.zarr")
    b = _make_store(
        tmp_path / "b.zarr",
        values=np.zeros((4, 4), dtype="float32"),
    )

    report = _compare(a, b)

    assert report.equivalent is False
    assert report.content_mismatches != []
    assert report.layout_mismatches == []
    assert any("values differ" in m for m in report.content_mismatches)


def test_layout_difference_classified_correctly(tmp_path: Path) -> None:
    a = _make_store(tmp_path / "a.zarr", chunks=(2, 2))
    b = _make_store(tmp_path / "b.zarr", chunks=(4, 4))

    report = _compare(a, b)

    assert report.equivalent is False
    assert report.content_mismatches == []
    assert report.layout_mismatches != []
    assert any("chunks" in m for m in report.layout_mismatches)


def test_mismatches_property_is_union(tmp_path: Path) -> None:
    a = _make_store(tmp_path / "a.zarr", chunks=(2, 2))
    b = _make_store(
        tmp_path / "b.zarr",
        chunks=(4, 4),
        values=np.zeros((4, 4), dtype="float32"),
    )

    report = _compare(a, b)

    assert report.mismatches == report.content_mismatches + report.layout_mismatches


# --- strict comparison ----------------------------------------------------------

_VALUES = (np.arange(16, dtype="float32") + 1).reshape(4, 4)
_FORMATS = pytest.mark.parametrize("fmt", [2, 3])
_Kind = StrictDifferenceKind
ZarrFmt = Literal[2, 3]


def _zarr_store(
    path: Path,
    fmt: ZarrFmt = 3,
    *,
    values: np.ndarray = _VALUES,
    fill: float | str | bytes | None = 0.0,
    attrs: dict | None = None,
    dims: tuple[str, ...] = ("y", "x"),
    arrays: tuple[str, ...] = ("data",),
    **create: Any,
) -> Path:
    """A store of *arrays* holding *values*, in format *fmt*; v2 spells dimensions as an attribute."""
    attributes = dict(attrs or {})
    if fmt == 2:
        attributes["_ARRAY_DIMENSIONS"] = list(dims)
    else:
        create["dimension_names"] = dims
    create.setdefault("chunks", (2, 2))
    create.setdefault("dtype", values.dtype)
    root = zarr.open_group(store=str(path), mode="w", zarr_format=fmt)
    for name in arrays:
        parent, _, leaf = name.rpartition("/")
        group = root.require_group(parent) if parent else root
        array = group.create_array(
            leaf, shape=values.shape, fill_value=fill, attributes=attributes, **create
        )
        if values.size:
            array[...] = values
    return path


def _strict(a: Path, b: Path, **kwargs):
    return strict_compare_zarr_stores(
        a.as_uri(), b.as_uri(), storage_type="local", storage_driver="fsspec", **kwargs
    )


@_FORMATS
@pytest.mark.parametrize(
    ("kind", "a_word", "b_word"),
    [
        (_Kind.NAN_PAYLOAD, 0x7FC00000, 0x7FC00001),
        (_Kind.SIGNED_ZERO, 0x00000000, 0x80000000),
        (_Kind.BYTE_ORDER, 0x3F800000, 0x0000803F),
        (_Kind.VALUE, 0x3F800000, 0x40000000),
    ],
)
def test_strict_one_element_bit_change_is_reported_by_kind(
    tmp_path: Path, fmt: ZarrFmt, kind: StrictDifferenceKind, a_word: int, b_word: int
) -> None:
    a_values, b_values = _VALUES.copy(), _VALUES.copy()
    a_values.view(np.uint32)[1, 2] = a_word
    b_values.view(np.uint32)[1, 2] = b_word

    report = _strict(
        _zarr_store(tmp_path / "a", fmt, values=a_values),
        _zarr_store(tmp_path / "b", fmt, values=b_values),
    )

    assert [(d.kind, d.count, d.index) for d in report.differences] == [(kind, 1, (1, 2))]
    assert (report.differences[0].a, report.differences[0].b) == (
        a_word.to_bytes(4, "little").hex(),
        b_word.to_bytes(4, "little").hex(),
    )


_STRINGS = pytest.mark.parametrize(
    ("dtype", "fill"), [pytest.param("<U6", "", id="utf32"), pytest.param("|S6", b"", id="bytes")]
)


@_FORMATS
@_STRINGS
def test_strict_fixed_width_strings_compare_equal_and_a_changed_string_is_a_value_difference(
    tmp_path: Path, fmt: ZarrFmt, dtype: str, fill: Any
) -> None:
    """Fixed-width string arrays compare bitwise: equal across chunkings, one change is one VALUE."""
    values = np.array([["a", "bc", ""], ["dddd", "e", "ffffff"]]).astype(dtype)
    other = values.copy()
    other[1, 1] = "z"
    a = _zarr_store(tmp_path / "a", fmt, values=values, fill=fill, chunks=(1, 3))

    same = _strict(a, _zarr_store(tmp_path / "b", fmt, values=values, fill=fill, chunks=(2, 3)))
    assert same.equal
    assert same.layout_differences != ()

    differ = _strict(a, _zarr_store(tmp_path / "c", fmt, values=other, fill=fill, chunks=(1, 3)))
    assert [(d.kind, d.count, d.index) for d in differ.differences] == [(_Kind.VALUE, 1, (1, 1))]


@_FORMATS
@pytest.mark.parametrize(
    ("dtype", "fill", "word", "other_word"),
    [
        pytest.param("<U6", "", "é😀", "z", id="utf32"),
        pytest.param("|S6", b"", b"ab", b"z", id="bytes"),
    ],
)
def test_strict_zero_dimensional_string_shorter_than_its_width_compares_equal_or_one_value_difference(
    tmp_path: Path, fmt: ZarrFmt, dtype: str, fill: Any, word: Any, other_word: Any
) -> None:
    """A shape () fixed-width string array holding a value shorter than its width compares by bits."""
    stores = [
        _zarr_store(
            tmp_path / name, fmt, values=np.array(w, dtype=dtype), fill=fill, chunks=(), dims=()
        )
        for name, w in (("a", word), ("b", word), ("c", other_word))
    ]

    assert _strict(stores[0], stores[1]).equal
    differ = _strict(stores[0], stores[2])
    assert [(d.kind, d.count, d.index) for d in differ.differences] == [(_Kind.VALUE, 1, ())]


def test_strict_variable_length_strings_stay_unsupported(tmp_path: Path) -> None:
    """A variable-length string array has no fixed byte width, so strict compare refuses it."""
    values = np.array(["a", "bc", "dddd"], dtype=object)
    stores = [
        _zarr_store(tmp_path / n, 3, values=values, dtype="str", fill="", chunks=(3,), dims=("x",))
        for n in "ab"
    ]

    report = _strict(*stores)

    assert not report.equal
    assert {d.kind for d in report.differences} == {_Kind.UNSUPPORTED}


@_FORMATS
@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"fill": 1.5}, [(_Kind.FILL, None)]),
        ({"fill": -0.0}, [(_Kind.FILL, None)]),
        ({"attrs": {"units": "C"}}, [(_Kind.ATTRIBUTES, "units")]),
        ({"attrs": {"units": "K", "extra": 1}}, [(_Kind.ATTRIBUTES, "extra")]),
        ({"dims": ("t", "x")}, [(_Kind.DIMENSION_NAMES, None)]),
        ({"dims": ("x", "y")}, [(_Kind.DIMENSION_NAMES, None)]),
    ],
)
def test_strict_semantic_metadata_change_fails_by_kind(
    tmp_path: Path, fmt: ZarrFmt, change: dict, expected: list
) -> None:
    a = _zarr_store(tmp_path / "a", fmt, attrs={"units": "K"})
    b = _zarr_store(tmp_path / "b", fmt, **{"attrs": {"units": "K"}, **change})

    assert [(d.kind, d.field) for d in _strict(a, b).differences] == expected


@_FORMATS
@pytest.mark.parametrize("swap", [False, True])
def test_strict_array_in_one_store_only_is_missing(
    tmp_path: Path, fmt: ZarrFmt, swap: bool
) -> None:
    both = _zarr_store(tmp_path / "both", fmt, arrays=("data", "extra"))
    one = _zarr_store(tmp_path / "one", fmt)

    report = _strict(*((one, both) if swap else (both, one)))

    assert [(d.kind, d.path) for d in report.differences] == [(_Kind.MISSING_ARRAY, "extra")]
    assert report.arrays == ("data",)


@_FORMATS
@pytest.mark.parametrize("image_at", ["", "g"])
def test_strict_stale_consolidated_image_fails_at_root_and_nested(
    tmp_path: Path, fmt: ZarrFmt, image_at: str
) -> None:
    a, b = (
        _zarr_store(tmp_path / name, fmt, attrs={"u": "fresh"}, arrays=("g/data",)) for name in "ab"
    )
    for store in (a, b):
        zarr.consolidate_metadata(str(store / image_at))
    assert _strict(a, b).equal
    # Only the image goes stale: the node documents of a and b stay equal.
    relative = "data" if image_at else "g/data"
    document = b / image_at / ("zarr.json" if fmt == 3 else ".zmetadata")
    content = json.loads(document.read_text())
    if fmt == 3:
        content["consolidated_metadata"]["metadata"][relative]["attributes"]["u"] = "stale"
    else:
        content["metadata"][f"{relative}/.zattrs"]["u"] = "stale"
    document.write_text(json.dumps(content))

    report = _strict(a, b)

    assert [(d.kind, d.path) for d in report.differences] == [(_Kind.CONSOLIDATED_IMAGE, image_at)]


@pytest.mark.parametrize(
    ("b_big_endian", "swapped", "kinds"),
    [(True, False, []), (False, True, [_Kind.BYTE_ORDER])],
)
def test_strict_v2_big_endian_matches_its_crossing_not_a_wrong_endian_view(
    tmp_path: Path, b_big_endian: bool, swapped: bool, kinds: list[StrictDifferenceKind]
) -> None:
    source = _zarr_store(tmp_path / "v2", 2, dtype=">f4")
    create: dict[str, Any] = {"serializer": BytesCodec(endian="big")} if b_big_endian else {}
    values = _VALUES.byteswap() if swapped else _VALUES
    target = _zarr_store(tmp_path / "v3", 3, values=values, **create)

    report = _strict(source, target)

    assert [(d.kind, d.count) for d in report.differences] == [(kind, 16) for kind in kinds]


@pytest.mark.parametrize(
    ("create", "fields"),
    [
        ({"chunks": (4, 4)}, {"chunks"}),
        ({"shards": (4, 4)}, {"shards", "shard_index"}),
        ({"compressors": None}, {"codecs"}),
    ],
)
def test_strict_equal_bits_in_other_chunks_shards_or_codecs_pass_as_layout(
    tmp_path: Path, create: dict, fields: set[str]
) -> None:
    report = _strict(_zarr_store(tmp_path / "a"), _zarr_store(tmp_path / "b", **create))

    assert report.equal
    assert {item.field for item in report.layout_differences} == fields


@pytest.mark.parametrize(
    ("expected_chunks", "found"), [((4, 4), []), ((2, 2), [("chunks", (2, 2), (4, 4))])]
)
def test_strict_target_must_hold_the_given_expected_layout(
    tmp_path: Path, expected_chunks: tuple[int, int], found: list
) -> None:
    a, b = _zarr_store(tmp_path / "a"), _zarr_store(tmp_path / "b", chunks=(4, 4))
    stored = json.loads((b / "data" / "zarr.json").read_text())
    expected = StoredLayout(
        3, expected_chunks, None, tuple(stored["codecs"]), stored["chunk_key_encoding"]
    )

    report = _strict(a, b, expected_layout={"data": expected})

    assert [(d.kind, d.field, d.a, d.b) for d in report.differences] == [
        (_Kind.LAYOUT, *item) for item in found
    ]


@pytest.mark.parametrize(
    ("v2_fill", "drop_chunk", "swap", "expected"),
    [
        (None, False, False, []),
        (None, True, False, [(_Kind.MISSING_CHUNK, None, 1), (_Kind.VALUE, None, 4)]),
        (0, False, False, [(_Kind.FILL, "v3_to_v2.fill_value_integer_null", None)]),
        (None, False, True, [(_Kind.FILL, "v2_to_v3.fill_value_null", None)]),
    ],
    ids=["accepted-null-fill-projection", "lost-chunk", "changed-fill-row", "reversed-arguments"],
)
def test_strict_v3_against_its_v2_export_judges_projection_rows(
    tmp_path: Path, v2_fill: int | None, drop_chunk: bool, swap: bool, expected: list
) -> None:
    values = (np.arange(16, dtype="int32") + 1).reshape(4, 4)
    v3 = _zarr_store(tmp_path / "v3", 3, values=values, fill=7)
    v2 = _zarr_store(tmp_path / "v2", 2, values=values, fill=v2_fill)
    if drop_chunk:
        (v2 / "data" / "1.1").unlink()

    report = _strict(*((v2, v3) if swap else (v3, v2)))

    assert [(d.kind, d.row, d.count) for d in report.differences] == expected
    assert (report.a_format, report.b_format) == ((2, 3) if swap else (3, 2))


@_FORMATS
def test_strict_changed_group_attribute_fails_at_the_group(tmp_path: Path, fmt: ZarrFmt) -> None:
    stores = [_zarr_store(tmp_path / name, fmt) for name in "ab"]
    for store, title in zip(stores, ("old", "new"), strict=True):
        zarr.open_group(store=str(store), mode="r+").attrs["title"] = title

    report = _strict(*stores)

    assert [(d.kind, d.path, d.field, d.a, d.b) for d in report.differences] == [
        (_Kind.ATTRIBUTES, "", "title", "old", "new")
    ]


@pytest.mark.parametrize("swap", [False, True])
def test_strict_v2_null_fill_differs_from_a_stored_fill_in_the_same_format(
    tmp_path: Path, swap: bool
) -> None:
    values = (np.arange(16, dtype="int32") + 1).reshape(4, 4)
    null, seven = (
        _zarr_store(tmp_path / n, 2, values=values, fill=f) for n, f in (("n", None), ("s", 7))
    )

    report = _strict(*((seven, null) if swap else (null, seven)))

    expected = (7, None) if swap else (None, 7)
    assert [(d.kind, d.path, d.a, d.b) for d in report.differences] == [
        (_Kind.FILL, "data", *expected)
    ]


def test_strict_target_field_no_crosswalk_row_writes_fails_as_projection(tmp_path: Path) -> None:
    values = (np.arange(16, dtype="int32") + 1).reshape(4, 4)
    v2 = _zarr_store(tmp_path / "v2", 2, values=values, fill=0)
    v3 = _zarr_store(tmp_path / "v3", 3, values=values, fill=0)
    assert _strict(v2, v3).equal
    document = v3 / "data" / "zarr.json"
    content = json.loads(document.read_text())
    content["extra_field"] = {"name": "extension", "must_understand": False}
    document.write_text(json.dumps(content))

    report = _strict(v2, v3)

    assert [(d.kind, d.path, d.field) for d in report.differences] == [
        (_Kind.PROJECTION, "data", "zarr.json:extra_field")
    ]


@pytest.mark.parametrize(
    ("b_last", "expected"), [(5, []), (99, [(_Kind.VALUE, 1, (4,), "05000000", "63000000")])]
)
def test_strict_uneven_one_dimensional_tail_is_compared_across_slabs(
    tmp_path: Path, b_last: int, expected: list
) -> None:
    a, b = (
        _zarr_store(
            tmp_path / name,
            2,
            values=np.array([1, 2, 3, 4, last], dtype="int32"),
            chunks=(2,),
            dims=("x",),
        )
        for name, last in (("a", 5), ("b", b_last))
    )

    report = _strict(a, b, slab_bytes=8)

    assert [(d.kind, d.count, d.index, d.a, d.b) for d in report.differences] == expected


def test_strict_store_with_both_formats_needs_an_explicit_format(tmp_path: Path) -> None:
    store = _zarr_store(tmp_path / "dual")
    (store / ".zgroup").write_text('{"zarr_format": 2}')

    with pytest.raises(ConfigurationError, match="holds both v2 and v3"):
        _strict(store, store)
    assert _strict(store, store, a_format=3, b_format=3).equal


@pytest.mark.parametrize("document", [".zattrs", ".zmetadata"])
def test_strict_store_with_v2_attributes_or_consolidated_metadata_beside_zarr_json_has_both_formats(
    tmp_path: Path, document: str
) -> None:
    store = _zarr_store(tmp_path / "dual")
    (store / document).write_text("{}")

    with pytest.raises(ConfigurationError, match="holds both v2 and v3"):
        _strict(store, store)


@_FORMATS
@pytest.mark.parametrize("nested", [False, True])
def test_strict_zero_dimensional_arrays_report_a_value_difference_at_the_empty_index(
    tmp_path: Path, fmt: ZarrFmt, nested: bool
) -> None:
    scalar = {"shape": (), "dtype": "float32", "fill_value": 0.0}
    stores = [tmp_path / "a", tmp_path / "b"]
    for path, value in zip(stores, (1.0, 2.0), strict=True):
        if nested:
            root = zarr.open_group(store=str(path), mode="w", zarr_format=fmt)
            root.require_group("g").create_array("s", **scalar)[...] = value
        else:
            zarr.create_array(store=str(path), zarr_format=fmt, **scalar)[...] = value

    report = _strict(*stores)

    assert [(d.kind, d.path, d.count, d.index) for d in report.differences] == [
        (_Kind.VALUE, "g/s" if nested else "", 1, ())
    ]


@_FORMATS
def test_strict_zero_extent_arrays_compare_equal(tmp_path: Path, fmt: ZarrFmt) -> None:
    empty = np.zeros((0, 4), dtype="float32")

    report = _strict(
        _zarr_store(tmp_path / "a", fmt, values=empty),
        _zarr_store(tmp_path / "b", fmt, values=empty),
    )

    assert (report.equal, report.arrays) == (True, ("data",))


def test_strict_difference_tallies_do_not_depend_on_the_classification_block_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    a_values = (np.arange(64, dtype="float32") + 1).reshape(8, 8)
    b_values = a_values.copy()
    a_flat, b_flat = a_values.view(np.uint32).reshape(-1), b_values.view(np.uint32).reshape(-1)
    # The first element of each kind: count, index, and the little-endian bytes of both sides
    # (flat 5 of the input holds 6.0, bytes 0000c040).
    expected = {
        _Kind.VALUE: (2, (0, 5), "0000c040", "0000c842"),
        _Kind.SIGNED_ZERO: (2, (2, 4), "00000000", "00000080"),
        _Kind.NAN_PAYLOAD: (2, (3, 6), "0000c07f", "0100c07f"),
        _Kind.BYTE_ORDER: (2, (1, 2), "0000803f", "3f800000"),
    }
    # Two elements of each kind, in different 16-byte blocks of the flat array.
    for flats, a_word, b_word in (
        ((5, 40), None, 0x42C80000),
        ((20, 50), 0x00000000, 0x80000000),
        ((30, 60), 0x7FC00000, 0x7FC00001),
        ((10, 45), 0x3F800000, 0x0000803F),
    ):
        for flat in flats:
            a_flat[flat] = a_flat[flat] if a_word is None else a_word
            b_flat[flat] = b_word
    a = _zarr_store(tmp_path / "a", values=a_values, chunks=(4, 4))
    b = _zarr_store(tmp_path / "b", values=b_values, chunks=(4, 4))
    blocks = []
    real_masks = strict_module._block_masks
    monkeypatch.setattr(
        strict_module, "_block_masks", lambda *args: blocks.append(1) or real_masks(*args)
    )

    def tallies():
        report = _strict(a, b)
        return {d.kind: (d.count, d.index, d.a, d.b) for d in report.differences}

    whole = tallies()
    whole_blocks, blocks[:] = len(blocks), []
    monkeypatch.setattr(strict_module, "_CLASSIFY_BLOCK_BYTES", 16)
    small = tallies()

    assert len(blocks) > whole_blocks
    assert small == whole
    assert small == expected


@pytest.mark.parametrize(
    ("b_word", "chunks", "exit_code", "stderr"),
    [
        (0x7FC00000, (2, 2), 0, ""),
        (0x7FC00001, (2, 2), 1, "nan_payload"),
        (0x3F800000, (2, 2), 1, "value"),
        (0x7FC00000, (4, 4), 0, "layout differences only"),
    ],
)
def test_cli_strict_compare_exit_code_follows_bit_differences_not_layout(
    tmp_path: Path, b_word: int, chunks: tuple[int, int], exit_code: int, stderr: str
) -> None:
    a_values, b_values = _VALUES.copy(), _VALUES.copy()
    a_values.view(np.uint32)[0, 0] = 0x7FC00000
    b_values.view(np.uint32)[0, 0] = b_word
    a = _zarr_store(tmp_path / "a", values=a_values)
    b = _zarr_store(tmp_path / "b", values=b_values, chunks=chunks)
    uris = [a.as_uri(), b.as_uri(), "--storage-type", "local", "--storage-driver", "fsspec"]

    result = CliRunner().invoke(cli, ["zarr", "compare", "--strict", *uris])

    assert result.exit_code == exit_code, result.stderr
    if stderr:
        assert stderr in result.stderr
    else:
        assert result.stderr == ""


@pytest.mark.parametrize(
    ("bound", "named", "anonymous", "message"),
    [
        ("obstore", "fsspec", False, "driver 'obstore'"),
        ("fsspec", "fsspec", True, "anonymous=True"),
    ],
    ids=["other-driver", "other-anonymous-flag"],
)
def test_strict_compare_refuses_a_bound_driver_that_contradicts_the_named_one(
    tmp_path: Path, bound: str, named: str, anonymous: bool, message: str
) -> None:
    store = _zarr_store(tmp_path / "s")
    driver = StorageDriverConfig.from_storage_config(
        StorageConfig(storage_type="local", storage_driver=bound, anonymous=anonymous)
    )
    with pytest.raises(ValueError, match=message):
        strict_compare_zarr_stores(
            store.as_uri(),
            store.as_uri(),
            storage_type="local",
            storage_driver=named,
            driver=driver,
        )


@pytest.mark.contract
@pytest.mark.parametrize("name", ["LayoutDifference", "StoredLayout"])
def test_sdk_exports_the_layout_types_of_strict_compare(name: str) -> None:
    import firecube.plugin_sdk as sdk

    assert getattr(sdk, name) is getattr(strict_module, name)
    assert name in sdk.__all__
