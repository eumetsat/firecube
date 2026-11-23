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

# pyright: reportMissingImports=false
from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np
import pytest
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.zarr._reserved_attrs import RESERVED_ARRAY_ATTRS
from firecube.core.zarr._reserved_root_attrs import (
    RESERVED_ROOT_ATTRS,
    assert_root_attrs_safe,
)
from firecube.ingestor.registry import loader
from firecube.sdk import WriteIntent, ZarrGroupSpec


def test_reserved_root_attrs_exact_frozenset() -> None:
    assert isinstance(RESERVED_ROOT_ATTRS, frozenset)
    assert {
        "firecube_slot_index_model",
        "firecube_slot_index_model_identity_hash",
        "firecube_resolved_index",
        "firecube_resolved_index_identity_hash",
        "firecube_last_modifier",
        "firecube_release",
    } == RESERVED_ROOT_ATTRS


def test_empty_attrs_are_allowed() -> None:
    assert assert_root_attrs_safe({}) is None


@pytest.mark.parametrize(
    ("attrs", "expected_name"),
    [
        ({"firecube_slot_index_model": "anything"}, "firecube_slot_index_model"),
        (
            {"firecube_slot_index_model_identity_hash": "a" * 64},
            "firecube_slot_index_model_identity_hash",
        ),
        ({"firecube_resolved_index": "{}"}, "firecube_resolved_index"),
        (
            {"firecube_resolved_index_identity_hash": "a" * 64},
            "firecube_resolved_index_identity_hash",
        ),
        ({"firecube_last_modifier": "{}"}, "firecube_last_modifier"),
        ({"firecube_release": "{}"}, "firecube_release"),
    ],
)
def test_reserved_names_raise_name_only(attrs: dict[str, str], expected_name: str) -> None:
    with pytest.raises(ValueError, match=expected_name):
        assert_root_attrs_safe(attrs)


def test_non_reserved_names_are_allowed() -> None:
    assert assert_root_attrs_safe({"user_attr": "value"}) is None


def test_mixed_attrs_raise_and_identify_offending_key() -> None:
    with pytest.raises(ValueError, match="firecube_slot_index_model"):
        assert_root_attrs_safe({"user_attr": "v", "firecube_slot_index_model": "x"})


def test_root_names_are_not_array_reserved_attrs() -> None:
    assert "firecube_slot_index_model" not in RESERVED_ARRAY_ATTRS
    assert "firecube_slot_index_model_identity_hash" not in RESERVED_ARRAY_ATTRS
    assert "firecube_resolved_index" not in RESERVED_ARRAY_ATTRS
    assert "firecube_resolved_index_identity_hash" not in RESERVED_ARRAY_ATTRS
    assert "firecube_last_modifier" not in RESERVED_ARRAY_ATTRS
    assert "firecube_release" not in RESERVED_ARRAY_ATTRS


@pytest.mark.parametrize(
    "template",
    [pytest.param("generic_zarr", id="symptom_p23_n4-generic_zarr"), "direct_zarr"],
)
def test_ingest_refuses_a_reserved_root_attr_with_exit_2_and_writes_no_zarr_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, template: str
) -> None:
    from cf_time_dim_test_plugin.ingestor import CFTimeDimIngestor
    from direct_zarr_capable_test_plugin import DirectZarrCapableTestIngestor

    reserved = {"firecube_release": "{}"}

    class GenericRootPlugin(CFTimeDimIngestor):
        PRODUCT_NAME = "reserved_root_generic"

        def get_batch_groups(self, items: Any, ctx: Any) -> list[str]:
            return ["/"]

        def build_dataset(self, group: str, items: Any, ctx: Any) -> Any:
            dataset = super().build_dataset(group, items, ctx)
            assert dataset is not None
            dataset.attrs.update(reserved)
            return dataset

    class DirectRootPlugin(DirectZarrCapableTestIngestor):
        PRODUCT_NAME = "reserved_root_direct"

        def zarr_schema(self, ctx: Any) -> list[ZarrGroupSpec]:
            (spec,) = super().zarr_schema(ctx)
            return [ZarrGroupSpec(group="/", arrays=spec.arrays, attrs=reserved)]

        def index_spec(self, ctx: Any) -> Any:
            spec = super().index_spec(ctx)
            (axis,) = spec.groups.values()
            return type(spec)(name=spec.name, groups={"/": axis})

        def build_write_intents(self, batch: Any, ctx: Any) -> list[WriteIntent]:
            resolved = self.resolved_index(ctx)
            infos = [(item, self.inspect_item(item, ctx)) for item in batch.items]
            return [
                WriteIntent(
                    group="/",
                    array="data",
                    ts_index=resolved.position("/", info.coordinate),
                    data=np.full((10,), float(item), dtype="float32"),
                    kind="1d",
                )
                for item, info in infos
                if info is not None
            ]

    plugin = {"generic_zarr": GenericRootPlugin, "direct_zarr": DirectRootPlugin}[template]
    monkeypatch.setitem(loader.AVAILABLE_INGESTORS, "reserved_root_plugin", plugin)
    source = tmp_path / "in"
    source.mkdir()
    (source / "dummy.nc").touch()
    store = tmp_path / "out.zarr"

    result = CliRunner().invoke(
        cli,
        [
            *("ingest", "reserved_root_plugin", "--input-data", source.as_uri()),
            *("--target", store.as_uri(), "--product-name", plugin.PRODUCT_NAME),
            *("--storage-type", "local", "--storage-driver", "fsspec"),
            *("--write-mode", "direct", "--option", "no_progress=true"),
        ],
    )

    assert result.exit_code == 2, (result.exit_code, result.output)
    assert "firecube_release" in result.output, result.output
    payload = [
        path.relative_to(store).as_posix()
        for path in store.rglob("*")
        if path.is_file() and ".firecube" not in path.relative_to(store).parts
    ]
    assert payload == [], f"Zarr payload keys written before the refusal: {payload}"
