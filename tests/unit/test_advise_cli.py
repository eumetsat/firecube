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

from dataclasses import FrozenInstanceError, dataclass
from pathlib import Path
from typing import Any
from unittest.mock import patch

import numpy as np
import pytest
import zarr
from click.testing import CliRunner, Result

import firecube
from firecube._product.advise import BatchSizeAdvice, GroupNotFoundError, NotAGroupError
from firecube.cli.main import cli
from firecube.core.errors import ConfigurationError
from tests.helpers.rows import table_row


@dataclass
class _FakeStorageConfig:
    base_uri: str
    storage_driver: str = "fsspec"
    endpoint_url: str | None = None
    access_key: str | None = None
    secret_key: str | None = None
    region: str | None = None
    anonymous: bool | None = None
    path_style: bool = True
    storage_type: str = "local"
    target_path: str | None = None
    bucket: str | None = None

    @property
    def target_uri(self) -> str:
        return self.base_uri


def _make_zarr_store(
    tmp_path: Path,
    *,
    time_chunk: int = 10,
    time_size: int = 20,
    spatial: int = 8,
) -> Path:
    store_path = tmp_path / "product.zarr"
    root = zarr.open_group(str(store_path), mode="w")
    grp = root.require_group("SEVIRI_L15")
    grp.create_array(
        "temp",
        shape=(time_size, spatial, spatial),
        chunks=(time_chunk, spatial, spatial),
        dtype=np.float32,
    )
    return store_path


def _invoke(tmp_path: Path, product: str, group: str) -> Result:
    runner = CliRunner()
    cfg = _FakeStorageConfig(base_uri=str(tmp_path))
    product_arg = product if "://" in product else (tmp_path / product).as_uri()
    with patch("firecube.cli.advise.get_storage_config", return_value=cfg):
        return runner.invoke(
            cli, ["advise", "batch-size", "--target", product_arg, "--group", group]
        )


def test_advise_batch_size(subtests: Any, tmp_path: Path) -> None:
    with table_row(subtests, "batch_size_recommends_chunk_aligned", tmp_path) as (workdir, _):
        _make_zarr_store(workdir, time_chunk=10)
        result = _invoke(workdir, "product.zarr", "SEVIRI_L15")
        assert result.exit_code == 0
        assert "pipeline_batch_size=10" in result.output

    with table_row(subtests, "batch_size_chunk_one", tmp_path) as (workdir, _):
        _make_zarr_store(workdir, time_chunk=1)
        result = _invoke(workdir, "product.zarr", "SEVIRI_L15")
        assert result.exit_code == 0
        assert (
            "any size works" in result.output.lower() or "any batch size" in result.output.lower()
        )

    with table_row(subtests, "batch_size_no_time_dim", tmp_path) as (workdir, _):
        store_path = workdir / "product.zarr"
        root = zarr.open_group(str(store_path), mode="w")
        grp = root.require_group("COORDS")
        grp.create_array("lat", shape=(100,), chunks=(100,), dtype=np.float32)
        result = _invoke(workdir, "product.zarr", "COORDS")
        assert result.exit_code == 0
        assert "no time dimension" in result.output.lower()

    with table_row(subtests, "batch_size_nonexistent_store", tmp_path) as (workdir, _):
        result = _invoke(workdir, "nonexistent.zarr", "FOO")
        assert result.exit_code == 4
        assert "Error:" in result.output
        assert "nonexistent.zarr does not exist" in result.output


@pytest.mark.contract
@pytest.mark.parametrize(("time_chunk", "recommended"), [(4, 4), (1, 10)])
def test_batch_size_method_advises_chunk_aligned_size(tmp_path, time_chunk, recommended):
    uri = _make_zarr_store(tmp_path, time_chunk=time_chunk).as_uri()
    with firecube.open_product(uri, format="zarr", require_label=False) as p:
        advice = p.advise.batch_size(group="SEVIRI_L15")

    assert advice == BatchSizeAdvice("SEVIRI_L15", time_chunk, recommended)
    with pytest.raises(FrozenInstanceError):
        advice.recommended = 1  # type: ignore[misc]


@pytest.mark.contract
@pytest.mark.parametrize(
    ("fmt", "group", "exc"),
    [
        ("zarr", "absent", GroupNotFoundError),
        ("zarr", "SEVIRI_L15/temp", NotAGroupError),
        ("parquet", "SEVIRI_L15", ConfigurationError),
    ],
    ids=["missing-group", "array-path", "parquet"],
)
def test_batch_size_method_refuses_bad_group_or_format(tmp_path: Path, fmt, group, exc) -> None:
    uri = _make_zarr_store(tmp_path).as_uri()
    match = r"'zarr'.*'parquet'" if exc is ConfigurationError else None
    with (
        firecube.open_product(uri, format=fmt, require_label=False) as p,
        pytest.raises(exc, match=match),
    ):
        p.advise.batch_size(group=group)
