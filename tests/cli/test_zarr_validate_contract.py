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

import dataclasses
from pathlib import Path
from typing import Any, cast

import pytest
import zarr
from click.testing import CliRunner

import firecube
from firecube.cli.main import cli
from firecube.core.errors import ConfigurationError
from firecube.core.storage.session import StorageSession
from firecube.core.zarr.validation import ZarrValidationReport


def _invoke_validate(args: list[str]):
    return CliRunner().invoke(cli, ["zarr", "validate", *args])


def test_file_uri_no_storage_flags(tmp_local_zarr: Path) -> None:
    result = _invoke_validate(["-t", tmp_local_zarr.as_uri(), "-g", "g1"])

    # The fixture group has no time dimension, so nothing is checked and the report is not valid.
    assert result.exit_code == 1
    assert '"is_valid": false' in result.output
    assert "Missing option" not in result.output
    assert "Traceback" not in result.output


def test_bare_path_rejected_with_uri_required_error(tmp_local_zarr: Path) -> None:
    result = _invoke_validate(["-t", str(tmp_local_zarr), "-g", "g1"])

    assert result.exit_code == 2
    assert "URI scheme required" in result.output
    assert "Traceback" not in result.output


def test_s3_uri_infers_storage_type(monkeypatch: Any) -> None:
    observed: dict[str, str] = {}

    class FakeFS:
        pass

    def fake_fs(self: StorageSession) -> FakeFS:
        observed["session_product_uri"] = self.product.product_uri.to_str()
        observed["session_protocol"] = self.product.product_uri.protocol
        observed["session_driver"] = self.driver.driver
        return FakeFS()

    def fake_validate_group_with_fs(
        fs: FakeFS,
        store_uri: Any,
        group_path: str,
        **kwargs: Any,
    ) -> ZarrValidationReport:
        assert isinstance(fs, FakeFS)
        observed["validator_store_uri"] = store_uri.to_str()
        observed["validator_group"] = group_path
        observed["on_timeout"] = str(kwargs["on_timeout"])
        return ZarrValidationReport(
            product=store_uri.to_str(),
            group=group_path,
            shape=[4],
            chunk_shape=[4],
            expected_chunks={"dim0": 1},
            max_indices={"dim0": 0},
            extra_chunks=[],
            chunks_processed=1,
        )

    monkeypatch.setattr(StorageSession, "fs", fake_fs)
    monkeypatch.setattr("firecube._api.zarr.validate_group_with_fs", fake_validate_group_with_fs)
    monkeypatch.setattr("firecube.core.product.open._recorded_label", lambda *a, **k: None)

    result = _invoke_validate(["-t", "s3://bucket/x.zarr", "-g", "g1"])

    assert result.exit_code == 0, result.output
    assert '"product": "s3://bucket/x.zarr"' in result.output
    assert '"group": "g1"' in result.output
    assert observed == {
        "session_product_uri": "s3://bucket/x.zarr",
        "session_protocol": "s3",
        "session_driver": "fsspec",
        "validator_store_uri": "s3://bucket/x.zarr",
        "validator_group": "g1",
        "on_timeout": "warn",
    }


def test_coherence_mismatch_rejected(tmp_local_zarr: Path) -> None:
    result = _invoke_validate(
        [
            "-t",
            tmp_local_zarr.as_uri(),
            "-g",
            "g1",
            "--storage-type",
            "s3",
            "--storage-driver",
            "fsspec",
        ]
    )

    assert result.exit_code == 2
    assert "incompatible" in result.output
    assert "Traceback" not in result.output


def test_missing_group_clean_error(tmp_local_zarr: Path) -> None:
    result = _invoke_validate(["-t", tmp_local_zarr.as_uri(), "-g", "definitely-not-here"])

    assert result.exit_code == 1
    assert "definitely-not-here" in result.output
    assert "Error:" in result.output
    assert "Traceback" not in result.output


@pytest.mark.contract
def test_validate_method_reports_valid_and_invalid_groups(tmp_local_zarr: Path) -> None:
    root = zarr.open_group(str(tmp_local_zarr), mode="r+")
    kw: dict[str, Any] = {"shape": (4,), "dtype": "i8", "chunks": (2,), "dimension_names": ["time"]}
    for name in ("time", "y"):
        cast(zarr.Group, root["g1"]).create_array(name, **kw)[:] = [1, 2, 3, 4]
    root.create_group("bad").create_array("y", **kw)
    with firecube.open_product(tmp_local_zarr.as_uri(), format="zarr", require_label=False) as p:
        valid = p.zarr.validate(group="g1", time_dim="time")
        invalid = p.zarr.validate(group="bad", time_dim="time")

    assert valid.is_valid is True
    assert invalid.is_valid is False
    assert invalid.validity_issues == ("time coordinate bad/time: missing",)


@pytest.mark.contract
@pytest.mark.parametrize(
    ("group", "pick"),
    [
        ("G", lambda r: r.expected_chunks),
        ("G", lambda r: r.max_indices),
        ("G", lambda r: r.absent_chunk_indices),
        ("G/lat", lambda r: r.static_marker_failures[0]),
    ],
    ids=["expected_chunks", "max_indices", "absent_chunk_indices", "static_marker_failure"],
)
def test_zarr_validation_mappings_refuse_item_assignment(
    tmp_path: Path, group: str, pick: Any
) -> None:
    root = zarr.open_group(str(tmp_path / "s.zarr"), mode="w")
    g = root.create_group("G")
    for name in ("timestamp", "firecube_timestamp_state"):
        g.create_array(name, shape=(4,), dtype="i8", chunks=(2,), dimension_names=["timestamp"])
    timestamp = g["timestamp"]
    assert isinstance(timestamp, zarr.Array)
    timestamp[:] = [0, 1, 2, 3]
    g.create_array("data", shape=(4,), dtype="f4", chunks=(2,), dimension_names=["timestamp"])
    g.create_array("lat", shape=(4,), dtype="f4", chunks=(4,), dimension_names=["lat"])
    uri = (tmp_path / "s.zarr").as_uri()
    with firecube.open_product(uri, format="zarr", require_label=False) as p:
        report = p.zarr.validate(group=group, time_dim="timestamp")

    mapping = pick(report)
    assert mapping, "the fixture store must give this mapping content"
    with pytest.raises(TypeError):
        mapping["added"] = 1


@pytest.mark.contract
def test_validate_refuses_an_on_timeout_outside_warn_and_fail(tmp_local_zarr: Path) -> None:
    with (
        firecube.open_product(tmp_local_zarr.as_uri(), format="zarr", require_label=False) as p,
        pytest.raises(ConfigurationError, match="on_timeout"),
    ):
        p.zarr.validate(group="g1", on_timeout="FAIL")  # type: ignore[arg-type]


@pytest.mark.contract
def test_zarr_validation_is_frozen_and_parquet_product_is_refused(tmp_local_zarr: Path) -> None:
    with firecube.open_product(tmp_local_zarr.as_uri(), format="zarr", require_label=False) as p:
        report = p.zarr.validate(group="g1")
    with pytest.raises(dataclasses.FrozenInstanceError):
        report.is_valid = True  # type: ignore[misc]
    parquet = firecube.open_product(tmp_local_zarr.as_uri(), format="parquet", require_label=False)
    with parquet as p, pytest.raises(ConfigurationError, match=r"'zarr'.*'parquet'"):
        p.zarr.validate(group="g1")
