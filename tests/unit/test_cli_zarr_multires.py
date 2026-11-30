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

from pathlib import Path
from unittest.mock import patch

from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.config import StorageConfig
from firecube.core.product.open import open_product
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.multires import ZarrMultiresBuilder
from tests.integration.test_cli_index_show import stamp_label


def test_multires_subcommand_registered() -> None:
    result = CliRunner().invoke(cli, ["zarr", "--help"])

    assert result.exit_code == 0
    assert "multires" in result.output


def test_multires_help() -> None:
    result = CliRunner().invoke(cli, ["zarr", "multires", "--help"])

    assert result.exit_code == 0
    assert len(result.output) > 0
    assert "Build multi-resolution Zarr pyramid" in result.output


def test_multires_rejects_missing_target() -> None:
    result = CliRunner().invoke(cli, ["zarr", "multires"])

    assert result.exit_code != 0
    assert "Missing option '-t' / '--target'" in result.output


def test_multires_unlabelled_store_refuses_with_adopt_recovery_command(tmp_path: Path) -> None:
    result = CliRunner().invoke(
        cli,
        [
            "zarr",
            "multires",
            "--target",
            (tmp_path / "fake.zarr").as_uri(),
            "--storage-type",
            "local",
            "--storage-driver",
            "fsspec",
        ],
    )

    assert result.exit_code == 2, result.output
    assert "firecube adopt --target" in result.output


def test_multires_invokes_builder(tmp_path: Path) -> None:
    stamp_label(tmp_path / "fake.zarr", "fake.zarr")
    with patch("firecube.core.zarr.multires.ZarrMultiresBuilder.build") as mock_build:
        mock_build.return_value = {
            "product": "fake.zarr",
            "group": "",
            "store_uri": (tmp_path / "fake.zarr").as_uri(),
            "layers": ["multires/0.5deg"],
        }

        result = CliRunner().invoke(
            cli,
            [
                "zarr",
                "multires",
                "--target",
                (tmp_path / "fake.zarr").as_uri(),
                "--storage-type",
                "local",
                "--storage-driver",
                "fsspec",
                "--resolutions",
                "0.5",
            ],
        )

    assert result.exit_code == 0, result.output
    mock_build.assert_called_once()
    cfg = mock_build.call_args.args[0]
    assert cfg.product == "fake.zarr"
    assert cfg.group == ""
    assert cfg.resolutions == [0.5]


def test_multires_cli_passes_recorded_label_distinct_from_basename(tmp_path: Path) -> None:
    """CLI uses the recorded label verbatim; URI basename is never inspected."""
    stamp_label(tmp_path / "store_v2.zarr", "logical_name")
    with patch("firecube.core.zarr.multires.ZarrMultiresBuilder.build") as mock_build:
        mock_build.return_value = {
            "product": "logical_name",
            "group": "",
            "store_uri": (tmp_path / "store_v2.zarr").as_uri(),
            "layers": ["multires/0.5deg"],
        }

        result = CliRunner().invoke(
            cli,
            [
                "zarr",
                "multires",
                "--target",
                (tmp_path / "store_v2.zarr").as_uri(),
                "--storage-type",
                "local",
                "--storage-driver",
                "fsspec",
                "--resolutions",
                "0.5",
            ],
        )

    assert result.exit_code == 0, result.output
    cfg = mock_build.call_args.args[0]
    assert cfg.product == "logical_name"


def test_multires_builder_store_uri_uses_explicit_product_name(tmp_path: Path) -> None:
    """Regression guard: URI basename must NOT influence store-URI resolution."""
    storage_config = StorageConfig(storage_type="local", storage_driver="fsspec")
    product_uri = StorageUri.from_local_path(tmp_path / "store_v2.zarr")
    explicit_name = "logical_name"
    root = tmp_path.as_uri()

    with open_product(
        product_uri, format="zarr", product_name=explicit_name, require_label=False
    ) as product:
        builder = ZarrMultiresBuilder(product, storage_config=storage_config)

        assert builder._store_uri_for(explicit_name) == f"{root}/store_v2.zarr"

        sibling_uri = builder._store_uri_for("other_product")
        assert sibling_uri == f"{root}/other_product"

        matched_basename = builder._store_uri_for("store_v2.zarr")
        assert matched_basename == f"{root}/store_v2.zarr"
