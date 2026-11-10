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

"""Row-by-row tests of the Zarr v2/v3 metadata crosswalk.

This is a new module because no existing test module covers a v2/v3 conversion;
`test_zarr_metadata_documents.py` is the enumeration contract lane. Inputs are
plain dicts parsed by `parse_node_document`, so no store is needed.
"""

from __future__ import annotations

import copy
import json
import struct
from typing import Any

import pytest

from firecube.cli._errors import classify
from firecube.cli._exit_codes import ExitCode
from firecube.core.errors import ConfigurationError
from firecube.core.zarr import crosswalk as cw
from firecube.core.zarr.metadata_documents import (
    MetadataDocument,
    NodeView,
    metadata_document_digest,
    parse_node_document,
)
from firecube.core.zarr.metadata_documents import MetadataDocumentKind as K

pytestmark = pytest.mark.contract

MIN = -(2**63)
DROP = object()
PATH = "g/a"
DIMS = {"_ARRAY_DIMENSIONS": ["y", "x"]}
UNITS = {"units": "seconds since 1970-01-01"}
BYTES = {"name": "bytes", "configuration": {"endian": "little"}}
BL2 = {"id": "blosc", "cname": "lz4", "clevel": 5, "shuffle": 1, "blocksize": 0}
BL3 = {"typesize": 4, "cname": "lz4", "clevel": 5, "shuffle": "shuffle", "blocksize": 0}
ZSTD = {"id": "zstd", "level": 3, "checksum": False}
V2_BASE = {
    "zarr_format": 2, "shape": [4, 3], "chunks": [2, 3], "dtype": "<f4", "compressor": None,
    "fill_value": 0.0, "order": "C", "filters": None,
}  # fmt: skip
V3_BASE = {
    "zarr_format": 3, "node_type": "array", "shape": [4, 3], "data_type": "float32",
    "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [2, 3]}},
    "chunk_key_encoding": {"name": "v2", "configuration": {"separator": "."}},
    "fill_value": 0.0, "codecs": [BYTES], "attributes": {"units": "1"}, "dimension_names": ["y", "x"],
}  # fmt: skip


def _mk(path: str, kind: K, content: Any) -> MetadataDocument:
    raw = json.dumps(content).encode()
    return MetadataDocument(path=path, kind=kind, raw=raw, digest=metadata_document_digest(raw))


def _edit(base: dict[str, Any], changes: dict[str, Any]) -> dict[str, Any]:
    out = {**base, **changes}
    return copy.deepcopy({k: v for k, v in out.items() if v is not DROP})


def v2a(attrs: Any = DIMS, **changes: Any) -> NodeView:
    zattrs = None if attrs is None else _mk(f"{PATH}/.zattrs", K.V2_ATTRS, attrs)
    doc = _mk(f"{PATH}/.zarray", K.V2_ARRAY, _edit(V2_BASE, changes))
    return parse_node_document(doc, attrs=zattrs)


def v3a(**changes: Any) -> NodeView:
    return parse_node_document(_mk(f"{PATH}/zarr.json", K.V3_ARRAY, _edit(V3_BASE, changes)))


def v2g(attrs: Any = None, **extra: Any) -> NodeView:
    zattrs = None if attrs is None else _mk(f"{PATH}/.zattrs", K.V2_ATTRS, attrs)
    return parse_node_document(
        _mk(f"{PATH}/.zgroup", K.V2_GROUP, {"zarr_format": 2, **extra}), attrs=zattrs
    )


def v3g(**extra: Any) -> NodeView:
    content = {"zarr_format": 3, "node_type": "group", "attributes": {}, **extra}
    return parse_node_document(_mk(f"{PATH}/zarr.json", K.V3_GROUP, content))


def same_fill(actual: Any, expected: Any) -> bool:
    """Equal fill values of the same JSON type; floats are compared by their bits."""
    if type(actual) is not type(expected):
        return False
    if isinstance(actual, float):
        return struct.pack(">d", actual) == struct.pack(">d", expected)
    return actual == expected


def parsed(result: cw.CrosswalkResult) -> NodeView:
    """Parse a crossing result back into a view, as a reader of the target store would."""
    docs = result.documents
    if result.zarr_format == 3:
        ((path, content),) = docs.items()
        kind = K.V3_ARRAY if content["node_type"] == "array" else K.V3_GROUP
        return parse_node_document(_mk(path, kind, content))
    group = f"{result.path}/.zgroup"
    kind, name = (K.V2_GROUP, group) if group in docs else (K.V2_ARRAY, f"{result.path}/.zarray")
    attrs = _mk(f"{result.path}/.zattrs", K.V2_ATTRS, docs[f"{result.path}/.zattrs"])
    return parse_node_document(_mk(name, kind, docs[name]), attrs=attrs)


def _cross(view: NodeView) -> cw.CrosswalkResult:
    return cw.to_v3(view) if view.zarr_format == 2 else cw.to_v2(view)


def case(name: str, **changes: Any) -> Any:
    return pytest.param(changes, id=name)


def dt(kind: str, unit: str) -> dict[str, Any]:
    name = f"numpy.{kind}64"
    return {"name": name, "configuration": {"unit": unit, "scale_factor": 1}}


V2_CASES = [
    case("f4-nan-blosc", fill_value="NaN", compressor=BL2),
    case("f4-negzero-sep-nested-attrs", fill_value=-0.0, dimension_separator="/",
         attrs={**DIMS, "k": [1, {"n": 2}]}),
    case("f8-neg-inf-zstd", dtype="<f8", fill_value="-Infinity", compressor={**ZSTD, "checksum": True}),
    case("f4-no-attrs-file", fill_value=1.5, attrs=None),
    case("f4-no-dimension-names", fill_value=2.0, attrs={"units": "m"}),
    case("f2-fill", dtype="<f2", fill_value=0.5),
    case("bool-blosc", dtype="|b1", fill_value=False, compressor=BL2),
    case("i4-fill-seven", dtype="<i4", fill_value=7),
    case("i2-null-fill", dtype="<i2", fill_value=None),
    case("u8-max", dtype="<u8", fill_value=2**64 - 1),
    case("f4-null-fill", fill_value=None),
    case("i8-time-nat", dtype="<i8", fill_value=MIN, compressor=BL2, attrs={**DIMS, **UNITS}),
    case("M8-ns-nat", dtype="<M8[ns]", fill_value="NaT"),
    case("m8-s-five", dtype="<m8[s]", fill_value=5, compressor={"id": "zstd", "level": 1}),
    case("f4-crc32c-filter-zstd", filters=[{"id": "crc32c", "location": "end"}], compressor=ZSTD),
    case("f4-crc32c-only", compressor={"id": "crc32c"}),
]  # fmt: skip
V3_CASES = [
    case("f4-negzero", fill_value=-0.0),
    case("f4-nan-zstd", fill_value="NaN",
         codecs=[BYTES, {"name": "zstd", "configuration": {"level": 0, "checksum": True}}]),
    case("f8-neg-inf-sep", data_type="float64", fill_value="-Infinity",
         chunk_key_encoding={"name": "v2", "configuration": {"separator": "/"}}),
    case("bool-blosc", data_type="bool", fill_value=True,
         codecs=[{"name": "bytes"}, {"name": "blosc", "configuration": {**BL3, "typesize": 1}}]),
    case("f4-crc32c-then-zstd",
         codecs=[BYTES, {"name": "crc32c"}, {"name": "zstd", "configuration": {"level": 3, "checksum": False}}]),
    case("f4-crc32c-only", codecs=[BYTES, {"name": "crc32c"}]),
    case("M8-ns-nat", data_type=dt("datetime", "ns"), fill_value=MIN),
    case("m8-s-five", data_type=dt("timedelta", "s"), fill_value=5),
    case("f4-no-dims-no-attrs", dimension_names=DROP, attributes=DROP),
    case("i8-time-nat", data_type="int64", fill_value=MIN, attributes=UNITS,
         codecs=[BYTES, {"name": "blosc", "configuration": {**BL3, "typesize": 8}}]),
]  # fmt: skip


def _normal_v2(view: NodeView) -> str:
    """The v2 document minus fill_value, with only the specification's defaults filled in.

    The fill is not folded here: `ROUND_TRIP_FILL` states it per case.
    """
    doc = copy.deepcopy(dict(view.document))
    attrs = view.attributes if isinstance(view.attributes, dict) else {}
    del doc["fill_value"]
    doc["filters"] = doc["filters"] or None
    doc.setdefault("dimension_separator", ".")
    codec = doc["compressor"] or {}
    codec.pop("typesize", None)
    defaults = {"zstd": {"checksum": False}, "crc32c": {"location": "end"}}
    for key, value in defaults.get(str(codec.get("id")), {}).items():
        codec.setdefault(key, value)
    return json.dumps({"zarray": doc, "zattrs": attrs}, sort_keys=True)


# The fill_value a v2 case holds after v2 to v3 to v2, written out per case (L1: an integer
# fill becomes null unless it is the int64 minimum of CF time; a null fill reads as zero).
ROUND_TRIP_FILL = {
    "f4-nan-blosc": "NaN",
    "f4-negzero-sep-nested-attrs": -0.0,
    "f8-neg-inf-zstd": "-Infinity",
    "f4-no-attrs-file": 1.5,
    "f4-no-dimension-names": 2.0,
    "f2-fill": 0.5,
    "bool-blosc": False,
    "i4-fill-seven": None,
    "i2-null-fill": None,
    "u8-max": None,
    "f4-null-fill": 0.0,
    "i8-time-nat": MIN,
    "M8-ns-nat": MIN,
    "m8-s-five": 5,
    "f4-crc32c-filter-zstd": 0.0,
    "f4-crc32c-only": 0.0,
}


@pytest.mark.parametrize("changes", V2_CASES)
def test_v2_array_round_trips_through_v3_with_rows_holding(changes, request):
    source = v2a(**changes)
    forward = cw.to_v3(source)
    target = parsed(forward)
    check = cw.check_rows(source, target)
    assert check.holds, [c for c in check.checks if not c.holds] or check.undeclared
    fields = [c.field for c in check.checks]
    assert len(fields) == len(set(fields)), "a target field has two writers"
    assert forward.requires_every_chunk is (changes.get("fill_value", 0.0) is None)
    back = cw.to_v2(target)
    assert cw.check_rows(target, parsed(back)).holds
    assert _normal_v2(parsed(back)) == _normal_v2(source)
    returned = back.documents[f"{PATH}/.zarray"]["fill_value"]
    assert same_fill(returned, ROUND_TRIP_FILL[request.node.callspec.id])


def test_v2_array_crosses_to_the_v3_document_the_specification_gives():
    source = v2a({**DIMS, "units": "K"}, fill_value="NaN", compressor=BL2, dimension_separator="/")
    assert dict(cw.to_v3(source).documents[f"{PATH}/zarr.json"]) == {
        "shape": [4, 3],
        "data_type": "float32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [2, 3]}},
        "chunk_key_encoding": {"name": "v2", "configuration": {"separator": "/"}},
        "fill_value": "NaN",
        "codecs": [BYTES, {"name": "blosc", "configuration": BL3}],
        "attributes": {"units": "K"},
        "dimension_names": ["y", "x"],
        "zarr_format": 3,
        "node_type": "array",
        "storage_transformers": [],
    }


@pytest.mark.parametrize("changes", V3_CASES)
def test_v3_array_projects_to_v2_and_back_to_the_same_document(changes):
    source = v3a(**changes)
    projected = cw.to_v2(source)
    target = parsed(projected)
    check = cw.check_rows(source, target)
    assert check.holds, [c for c in check.checks if not c.holds] or check.undeclared
    assert not projected.requires_every_chunk
    expected = {**source.document, "storage_transformers": []}
    expected["attributes"] = source.document.get("attributes", {})
    returned = cw.to_v3(target).documents[f"{PATH}/zarr.json"]
    assert json.dumps(returned, sort_keys=True) == json.dumps(expected, sort_keys=True)


@pytest.mark.parametrize(
    ("source", "cross", "expected"),
    [
        (v2g({"t": 1}), cw.to_v3, {"zarr_format": 3, "node_type": "group", "attributes": {"t": 1}}),
        (v3g(consolidated_metadata={"kind": "inline"}), cw.to_v2, {"zarr_format": 2}),
    ],
    ids=["v2-group", "v3-group-drops-consolidated-image"],
)
def test_group_crosses_with_attributes_and_without_consolidated_image(source, cross, expected):
    result = cross(source)
    assert next(iter(result.documents.values())) == expected
    assert cw.check_rows(source, parsed(result)).holds


def test_every_preserve_and_project_row_is_written_by_some_case():
    written: set[str] = set()
    for param in V2_CASES:
        written.update(cw.to_v3(v2a(**param.values[0])).rows)
    for param in V3_CASES:
        written.update(cw.to_v2(v3a(**param.values[0])).rows)
    written.update(cw.to_v3(v2g()).rows, cw.to_v2(v3g()).rows)
    written.update(cw.to_v2(v3a(data_type="int16", fill_value=3)).rows)
    declared = {r.id for r in cw.CROSSWALK_ROWS if r.action is not cw.RowAction.REFUSE and r.fields}
    assert declared - written == set()


# --- refusals ----------------------------------------------------------------

SHARDED = {"name": "sharding_indexed", "configuration": {"chunk_shape": [1, 3], "codecs": [BYTES]}}
BIG = {"name": "bytes", "configuration": {"endian": "big"}}
GZIP = {"name": "gzip", "configuration": {"level": 1}}
KEY_DEFAULT = {"name": "default", "configuration": {"separator": "/"}}
R2, R3 = "v2_to_v3.refuse.", "v3_to_v2.refuse."
REFUSALS = [
    (R2 + "missing_keys", v2a, {"filters": DROP}),
    (R2 + "unknown_keys", v2a, {"extra_key": 1}),
    (R2 + "unknown_keys", v2g, {"extra_key": 1}),
    (R2 + "attributes_not_object", v2a, {"attrs": [1]}),
    (R2 + "attributes_not_object", v2g, {"attrs": [1]}),
    (R2 + "chunk_grid", v2a, {"chunks": [0, 3]}),
    (R2 + "dimension_separator", v2a, {"dimension_separator": "\\"}),
    (R2 + "order", v2a, {"order": "F"}),
    (R2 + "data_type", v2a, {"dtype": "<c8"}),
    (R2 + "codecs", v2a, {"compressor": {"id": "lz4", "acceleration": 1}}),
    (R2 + "fill_value", v2a, {"dtype": "<i4", "fill_value": 1.5}),
    (R2 + "dimension_names", v2a, {"attrs": {"_ARRAY_DIMENSIONS": ["y"]}}),
    (R3 + "missing_keys", v3a, {"codecs": DROP}),
    (R3 + "unknown_keys", v3a, {"extra_key": {"must_understand": False}}),
    (R3 + "unknown_keys", v3g, {"extra_key": 1}),
    (R3 + "attributes_not_object", v3a, {"attributes": [1]}),
    (R3 + "attributes_not_object", v3g, {"attributes": [1]}),
    (R3 + "chunk_grid", v3a, {"chunk_grid": {"name": "rectilinear", "configuration": {}}}),
    (R3 + "chunk_key_encoding", v3a, {"chunk_key_encoding": KEY_DEFAULT}),
    (R3 + "storage_transformers", v3a, {"storage_transformers": [{"name": "x"}]}),
    (R3 + "data_type", v3a, {"data_type": "complex64"}),
    (R3 + "shards", v3a, {"codecs": [SHARDED]}),
    (R3 + "big_endian", v3a, {"codecs": [BIG]}),
    (R3 + "codecs", v3a, {"codecs": [BYTES, GZIP]}),
    (R3 + "fill_nan_payload", v3a, {"fill_value": "0x7fc00001"}),
    (R3 + "fill_hex", v3a, {"fill_value": "0x3fc00000"}),
    (R3 + "fill_value", v3a, {"fill_value": "abc"}),
    (R3 + "dimension_names", v3a, {"dimension_names": ["y"]}),
    (R3 + "array_dimensions_attribute", v3a, {"attributes": DIMS}),
]  # fmt: skip


@pytest.mark.parametrize(
    ("row", "build", "changes"), REFUSALS, ids=[f"{r}-{i}" for i, (r, _, _) in enumerate(REFUSALS)]
)
def test_refusal_row_raises_with_its_row_id_and_the_node_path(row, build, changes):
    view = build(**changes)
    with pytest.raises(cw.CrosswalkRefusedError) as raised:
        _cross(view)
    refusal = next(r for r in raised.value.refusals if r.row == row)
    assert refusal.path == PATH
    assert refusal.message.parts["row"] == row
    context = raised.value.context
    assert (context.array_path if view.node_type == "array" else context.group) == PATH


def test_every_refusal_row_of_the_table_has_a_case():
    refusals = {r.id for r in cw.CROSSWALK_ROWS if r.action is cw.RowAction.REFUSE}
    assert {row for row, _, _ in REFUSALS} == refusals


def test_crosswalk_has_52_unique_row_ids():
    ids = [r.id for r in cw.CROSSWALK_ROWS]
    assert len(ids) == len(set(ids)) == 52


@pytest.mark.parametrize(
    ("build", "changes"),
    [
        (v2a, {"extra_key": 1, "order": "F", "dimension_separator": "\\", "chunks": [0, 3]}),
        (v3a, {"extra_key": 1, "storage_transformers": [{"name": "x"}],
               "chunk_key_encoding": {"name": "default"}, "dimension_names": ["y"], "attributes": DIMS}),
    ],
    ids=["v2", "v3"],
)  # fmt: skip
def test_refusals_are_returned_in_row_order(build, changes):
    with pytest.raises(cw.CrosswalkRefusedError) as raised:
        _cross(build(**changes))
    found = [r.row for r in raised.value.refusals]
    table = [r.id for r in cw.CROSSWALK_ROWS]
    assert len(found) >= 4
    assert found == sorted(found, key=table.index)


def test_crosswalk_refusal_is_a_configuration_error_with_usage_exit_code():
    with pytest.raises(cw.CrosswalkRefusedError) as raised:
        cw.to_v3(v2a(order="F"))
    assert isinstance(raised.value, ConfigurationError)
    assert classify(raised.value) is ExitCode.USAGE


# --- R-b (L1) ------------------------------------------------------------------

I64 = {"data_type": "int64"}
R_B = [
    ("int8-null", {"data_type": "int8", "fill_value": -3, "codecs": [{"name": "bytes"}]}, None),
    ("int32-null", {"data_type": "int32", "fill_value": 0}, None),
    ("uint16-null", {"data_type": "uint16", "fill_value": 65535}, None),
    ("uint64-null", {"data_type": "uint64", "fill_value": 2**64 - 1}, None),
    ("int64-null", {**I64, "fill_value": 5}, None),
    ("int64-min-without-units-null", {**I64, "fill_value": MIN}, None),
    ("int32-seven-null", {"data_type": "int32", "fill_value": 7}, None),
    ("uint8-null", {"data_type": "uint8", "fill_value": 255, "codecs": [{"name": "bytes"}]}, None),
    ("int64-min-units-without-since-null", {**I64, "fill_value": MIN, "attributes": {"units": "m"}}, None),
    ("int64-min-units-seconds-null", {**I64, "fill_value": MIN, "attributes": {"units": "seconds"}}, None),
    ("int64-min-units-SECONDS-null", {**I64, "fill_value": MIN, "attributes": {"units": "SECONDS"}}, None),
    ("int64-min-units-s-null", {**I64, "fill_value": MIN, "attributes": {"units": "s"}}, None),
    ("int64-min-units-capital-Since-null",
     {**I64, "fill_value": MIN, "attributes": {"units": "Since 1970-01-01"}}, None),
    ("int64-min-units-non-string-null", {**I64, "fill_value": MIN, "attributes": {"units": 5}}, None),
    ("int64-min-units-minutes-since-keeps-fill",
     {**I64, "fill_value": MIN, "attributes": {"units": "minutes since"}}, MIN),
    ("int64-min-units-days-since-keeps-fill",
     {**I64, "fill_value": MIN, "attributes": {"units": "days since 1970-01-01"}}, MIN),
    ("int64-min-units-seconds-since-2000-keeps-fill",
     {**I64, "fill_value": MIN, "attributes": {"units": "seconds since 2000-01-01"}}, MIN),
    ("int32-min-with-since-units-null", {"data_type": "int32", "fill_value": -(2**31), "attributes": UNITS}, None),
    ("int64-time-zero-fill-null", {**I64, "fill_value": 0, "attributes": UNITS}, None),
    ("int64-time-nat-keeps-fill", {**I64, "fill_value": MIN, "attributes": UNITS}, MIN),
    ("bool-keeps-fill", {"data_type": "bool", "fill_value": True, "codecs": [{"name": "bytes"}]}, True),
    ("float32-keeps-fill", {"fill_value": 2.5}, 2.5),
    ("float32-negative-zero-keeps-sign", {"fill_value": -0.0}, -0.0),
    ("float32-positive-zero-keeps-sign", {"fill_value": 0.0}, 0.0),
    ("float64-neg-inf-keeps-fill", {"data_type": "float64", "fill_value": "-Infinity"}, "-Infinity"),
    ("float64-nan-keeps-fill", {"data_type": "float64", "fill_value": "NaN"}, "NaN"),
    ("datetime-keeps-fill", {"data_type": dt("datetime", "s"), "fill_value": 0}, 0),
]  # fmt: skip


@pytest.mark.parametrize(("name", "changes", "fill"), R_B, ids=[c[0] for c in R_B])
def test_v2_fill_is_null_for_integers_except_time_nat_and_flags_every_chunk(name, changes, fill):
    result = cw.to_v2(v3a(**changes))
    written = result.documents[f"{PATH}/.zarray"]["fill_value"]
    assert same_fill(written, fill)
    assert result.requires_every_chunk is (fill is None)


@pytest.mark.parametrize(
    ("changes", "fill"),
    [
        ({"fill_value": None}, 0.0),
        ({"dtype": "|b1", "fill_value": None}, False),
        ({"dtype": "<i4", "fill_value": None}, 0),
        ({"dtype": "<M8[s]", "fill_value": None}, MIN),
        ({"fill_value": 1.0}, 1.0),
        ({"fill_value": -0.0}, -0.0),
        ({"fill_value": 0.0}, 0.0),
        ({"fill_value": "NaN"}, "NaN"),
        ({"dtype": "<f8", "fill_value": "-Infinity"}, "-Infinity"),
        ({"dtype": "<i4", "fill_value": 7}, 7),
        ({"dtype": "|u1", "fill_value": 255}, 255),
        ({"dtype": "<i8", "fill_value": 5}, 5),
        ({"dtype": "<i8", "fill_value": MIN}, MIN),
        ({"dtype": "|b1", "fill_value": True}, True),
        ({"dtype": "<M8[ns]", "fill_value": "NaT"}, MIN),
    ],
    ids=[
        "float-null", "bool-null", "int-null", "datetime-null", "float-one", "float-negative-zero",
        "float-positive-zero", "float-nan", "float64-neg-inf", "int32-seven", "uint8-max", "int64-five",
        "int64-min", "bool-true", "datetime-nat-string",
    ],
)  # fmt: skip
def test_v3_fill_from_a_v2_fill_keeps_its_value_and_a_null_flags_every_chunk(changes, fill):
    result = cw.to_v3(v2a(**changes))
    assert same_fill(result.documents[f"{PATH}/zarr.json"]["fill_value"], fill)
    assert result.requires_every_chunk is (changes["fill_value"] is None)


# --- isolation and malformed input -----------------------------------------------


def test_editing_a_returned_document_changes_neither_the_source_nor_the_next_result():
    source = v2a({**DIMS, "nested": {"values": [1]}})
    before = copy.deepcopy(dict(source.attributes))
    document = cw.to_v3(source).documents[f"{PATH}/zarr.json"]
    document["storage_transformers"].append({"name": "unexpected"})
    document["attributes"]["nested"]["values"].append(2)
    assert source.attributes == before
    again = cw.to_v3(source).documents[f"{PATH}/zarr.json"]
    assert again["storage_transformers"] == []
    assert again["attributes"]["nested"] == {"values": [1]}
    target = parse_node_document(_mk(f"{PATH}/zarr.json", K.V3_ARRAY, document))
    assert cw.check_rows(source, target).holds is False


def test_editing_a_row_check_expectation_leaves_the_source_view_unchanged():
    source = v3a(attributes={"nested": {"values": [1]}}, codecs=[BYTES, {"name": "crc32c"}])
    original = copy.deepcopy(dict(source.document))
    for check in cw.check_rows(source, parsed(cw.to_v2(source))).checks:
        if isinstance(check.expected, list):
            check.expected.append("x")
        elif isinstance(check.expected, dict):
            check.expected["x"] = 1
    assert dict(source.document) == original


def _blosc3(**over: Any) -> dict[str, Any]:
    return {"codecs": [BYTES, {"name": "blosc", "configuration": {**BL3, **over}}]}


MALFORMED = [
    ("v3-data-type-name-list", v3a, {"data_type": {**dt("datetime", "ns"), "name": []}}),
    ("v3-time-unit-list", v3a, {"data_type": {"name": dt("datetime", "s")["name"],
                                              "configuration": {"unit": [], "scale_factor": 1}}}),
    ("v2-blosc-cname-list", v2a, {"compressor": {**BL2, "cname": []}}),
    ("v2-blosc-shuffle-list", v2a, {"compressor": {**BL2, "shuffle": []}}),
    ("v2-blosc-typesize-text", v2a, {"compressor": {**BL2, "typesize": "invalid"}}),
    ("v3-blosc-cname-list", v3a, _blosc3(cname=[])),
    ("v3-blosc-shuffle-list", v3a, _blosc3(shuffle=[])),
    ("v3-blosc-typesize-text", v3a, _blosc3(typesize="invalid")),
    ("v3-blosc-typesize-zero", v3a, _blosc3(typesize=0)),
    ("v3-blosc-typesize-negative", v3a, _blosc3(typesize=-1)),
]  # fmt: skip


@pytest.mark.parametrize(("name", "build", "changes"), MALFORMED, ids=[m[0] for m in MALFORMED])
def test_malformed_nested_field_is_refused_never_a_type_error(name, build, changes):
    with pytest.raises(cw.CrosswalkRefusedError):
        _cross(build(**changes))
