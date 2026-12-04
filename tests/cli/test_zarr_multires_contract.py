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
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner
from dask.config import set as dask_config_set

from firecube.cli.main import cli
from tests.integration.test_cli_index_show import stamp_label


def _invoke_multires(args: list[str]):
    return CliRunner().invoke(cli, ["zarr", "multires", *args])


def _store_bytes(root: Path) -> dict[str, bytes]:
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_coherence_mismatch_rejected() -> None:
    result = _invoke_multires(
        [
            "--target",
            "file:///tmp/x.zarr",
            "--storage-type",
            "s3",
            "--storage-driver",
            "fsspec",
            "--resolutions",
            "2",
        ]
    )

    assert result.exit_code == 2
    assert "incompatible" in result.output
    assert "Traceback" not in result.output


@pytest.mark.parametrize("had_snapshot", [False, True], ids=["creates_none", "refreshes_existing"])
def test_multires_snapshot_never_created_and_refreshed_when_present(
    tmp_path: Path, had_snapshot: bool
) -> None:
    store = tmp_path / "x.zarr"
    ds = xr.Dataset(
        {"FWI": (["lat", "lon"], np.ones((2, 2), dtype="f4"))},
        coords={"lat": [0.0, 1.0], "lon": [0.0, 1.0]},
    )
    ds.to_zarr(store, zarr_format=3, consolidated=had_snapshot)
    stamp_label(store, "pn")

    flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "45"]
    result = _invoke_multires(["--target", store.as_uri(), *flags])

    assert result.exit_code == 0, result.output
    snapshot = json.loads((store / "zarr.json").read_text()).get("consolidated_metadata")
    if had_snapshot:
        assert {"multires/45.0deg", "multires/45.0deg/FWI"} <= set(snapshot["metadata"])
    else:
        assert snapshot is None


@pytest.mark.contract
def test_repro_multires_named_group(tmp_path: Path) -> None:
    store = tmp_path / "x.zarr"
    axis = [0.0, 1.0, 2.0, 3.0]
    ds = xr.Dataset(
        {"FWI": (["lat", "lon"], np.ones((4, 4), dtype="f4"))},
        coords={"lat": axis, "lon": axis},
    )
    ds.to_zarr(store, group="g", zarr_format=3, consolidated=False)
    stamp_label(store, "pn")

    flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "2"]
    result = _invoke_multires(["--target", store.as_uri(), "-g", "g", *flags])

    assert result.exit_code == 0, result.output
    level = store / "g" / "multires" / "2.0deg"
    assert json.loads((level / "FWI" / "zarr.json").read_text())["shape"] == [2, 2]
    assert not (store / "multires").exists()


@pytest.mark.contract
def test_repro_multires_coordinate_names(tmp_path: Path) -> None:
    store = tmp_path / "x.zarr"
    axis = [0.0, 1.0, 2.0, 3.0]
    ds = xr.Dataset(
        {"FWI": (["latitude", "longitude"], np.ones((4, 4), dtype="f4"))},
        coords={"latitude": axis, "longitude": axis},
    )
    ds.to_zarr(store, zarr_format=3, consolidated=False)
    stamp_label(store, "pn")

    flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "2"]
    result = _invoke_multires(
        [
            "--target",
            store.as_uri(),
            "--lat-name",
            "latitude",
            "--lon-name",
            "longitude",
            *flags,
        ]
    )

    assert result.exit_code == 0, result.output
    level = store / "multires" / "2.0deg"
    assert json.loads((level / "FWI" / "zarr.json").read_text())["shape"] == [2, 2]


@pytest.mark.contract
def test_multires_dry_run_writes_no_level_and_leaves_snapshot_and_control_plane(
    tmp_path: Path,
) -> None:
    store = tmp_path / "x.zarr"
    ds = xr.Dataset(
        {"FWI": (["lat", "lon"], np.ones((2, 2), dtype="f4"))},
        coords={"lat": [0.0, 1.0], "lon": [0.0, 1.0]},
    )
    ds.to_zarr(store, zarr_format=3, consolidated=True)
    stamp_label(store, "pn")
    before = _store_bytes(store)  # includes `.firecube/`, so no claim, run or stamp either

    flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "45"]
    result = _invoke_multires(["--target", store.as_uri(), *flags, "--dry-run"])

    assert result.exit_code == 0, result.output
    assert "45" in result.output
    assert _store_bytes(store) == before and not (store / "multires").exists()


@pytest.mark.contract
def test_repro_multires_missing_coordinate(tmp_path: Path) -> None:
    store = tmp_path / "x.zarr"
    ds = xr.Dataset(
        {"FWI": (["latitude", "longitude"], np.ones((2, 2), dtype="f4"))},
        coords={"latitude": [0.0, 1.0], "longitude": [0.0, 1.0]},
    )
    ds.to_zarr(store, zarr_format=3, consolidated=False)
    stamp_label(store, "pn")

    before = _store_bytes(store)

    flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "45"]
    result = _invoke_multires(["--target", store.as_uri(), *flags])

    assert result.exit_code == 2, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Traceback" not in result.output
    lines = [line for line in result.output.splitlines() if line.startswith("Error:")]
    assert len(lines) == 1, result.output
    assert "lat" in lines[0]
    assert _store_bytes(store) == before


@pytest.mark.contract
def test_repro_multires_2d_coordinates(tmp_path: Path) -> None:
    store = tmp_path / "x.zarr"
    lat2d = np.array([[0.0, 0.0], [1.0, 1.0]])
    lon2d = np.array([[0.0, 1.0], [0.0, 1.0]])
    ds = xr.Dataset(
        {"FWI": (["y", "x"], np.ones((2, 2), dtype="f4"))},
        coords={"latitude": (["y", "x"], lat2d), "longitude": (["y", "x"], lon2d)},
    )
    ds.to_zarr(store, group="g", zarr_format=3, consolidated=False)
    stamp_label(store, "pn")
    before = _store_bytes(store)

    flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "45"]
    result = _invoke_multires(
        [
            "--target",
            store.as_uri(),
            "-g",
            "g",
            "--lat-name",
            "latitude",
            "--lon-name",
            "longitude",
            *flags,
        ]
    )

    assert result.exit_code == 2, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Traceback" not in result.output
    lines = [line for line in result.output.splitlines() if line.startswith("Error:")]
    assert len(lines) == 1, result.output
    assert "latitude" in lines[0] or "longitude" in lines[0]
    assert "dimension" in lines[0].lower()
    assert _store_bytes(store) == before


def test_case_insensitive_flags_accepted(tmp_path: Path) -> None:
    result = _invoke_multires(
        [
            "--target",
            (tmp_path / "x.zarr").as_uri(),
            "--storage-type",
            "LOCAL",
            "--storage-driver",
            "FSSPEC",
            "--resolutions",
            "2",
        ]
    )

    assert "Invalid value" not in result.output


@pytest.mark.contract
def test_multires_refused_under_exclusive_maintenance(tmp_path: Path) -> None:
    from firecube.core.controlplane import ChunkManager
    from tests.helpers.maintenance import hold_exclusive_maintenance
    from tests.helpers.storage import make_test_binding

    store = tmp_path / "x.zarr"
    ds = xr.Dataset(
        {"FWI": (["lat", "lon"], np.ones((4, 4), dtype="f4"))},
        coords={"lat": [0.0, 1.0, 2.0, 3.0], "lon": [0.0, 1.0, 2.0, 3.0]},
    )
    ds.to_zarr(store, zarr_format=3, consolidated=False)
    (tmp_path / "ws").mkdir()
    manager = ChunkManager(binding=make_test_binding(tmp_path, product="x.zarr"), workspace=tmp_path / "ws")  # fmt: skip
    try:
        with hold_exclusive_maintenance(manager, "x.zarr", "other-maintenance-run"):
            before = {k: v for k, v in _store_bytes(store).items() if not k.startswith(".firecube")}
            flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "2"]
            result = _invoke_multires(["--target", store.as_uri(), *flags])
    finally:
        manager.close()

    after = {k: v for k, v in _store_bytes(store).items() if not k.startswith(".firecube")}
    assert result.exit_code == 1, result.output
    assert "maintenance" in result.output.lower()
    assert after == before


@pytest.mark.parametrize(("claimed", "other"), [("logical_name", None), ("b.zarr", "a.zarr")])
def test_library_multires_checks_written_store_when_name_differs(
    tmp_path: Path, claimed: str, other: str | None
) -> None:
    from firecube.core.config import StorageConfig
    from firecube.core.controlplane import ChunkManager
    from firecube.core.errors import ProductUnderMaintenanceError
    from firecube.core.product.open import open_product
    from firecube.core.storage.uri import StorageUri
    from firecube.core.zarr.multires import MultiresConfig, ZarrMultiresBuilder
    from tests.helpers.maintenance import hold_exclusive_maintenance
    from tests.helpers.storage import make_test_binding

    store = tmp_path / (claimed if other else "physical.zarr")
    xr.Dataset({"v": (["lat", "lon"], np.ones((4, 4)))}, coords={"lat": range(4), "lon": range(4)}).to_zarr(store, zarr_format=3, consolidated=False)  # fmt: skip
    held = make_test_binding(tmp_path, product=store.name)
    held = replace(held, identity=replace(held.identity, product_name=claimed))
    holder = ChunkManager(binding=held, workspace=tmp_path)
    with (
        hold_exclusive_maintenance(holder, claimed, "other-run"),
        open_product(
            StorageUri.from_local_path(tmp_path / (other or store.name)),
            format="zarr",
            product_name=other or claimed,
            require_label=False,
        ) as product,
        pytest.raises(ProductUnderMaintenanceError),
    ):
        builder = ZarrMultiresBuilder(
            product, storage_config=StorageConfig(storage_type="local", storage_driver="fsspec")
        )
        builder.build(MultiresConfig(product=claimed, group="", resolutions=[2.0]))
    assert not (store / "multires").exists()


@pytest.fixture
def labelled_store(tmp_path: Path) -> Path:
    """A one-group store labelled `precip_daily` on a 1-degree grid, as the guard baseline ran."""
    store = tmp_path / "mr.zarr"
    ds = xr.Dataset(
        {"precipitation": (["timestamp", "lat", "lon"], np.ones((3, 4, 4), dtype="f4"))},
        coords={
            "timestamp": np.arange(3),
            "lat": [0.0, 1.0, 2.0, 3.0],
            "lon": [0.0, 1.0, 2.0, 3.0],
        },
    )
    ds.to_zarr(store, group="default", zarr_format=3, consolidated=False)
    stamp_label(store, "precip_daily")
    return store


def _multires_stdout(store: Path, *extra: str) -> str:
    result = _invoke_multires(["-t", store.as_uri(), "-g", "default", *extra])
    assert result.exit_code == 0, result.output
    return result.stdout.replace(str(store.parent), "<WORK>")


@pytest.mark.contract
def test_multires_build_stdout_is_byte_stable(labelled_store: Path) -> None:
    assert _multires_stdout(labelled_store) == (
        '{\n  "product": "precip_daily",\n  "group": "default",\n'
        '  "store_uri": "file://<WORK>/mr.zarr",\n  "layers": [\n'
        '    "default/multires/1.0deg",\n    "default/multires/0.5deg"\n  ]\n}\n'
    )


@pytest.mark.contract
def test_multires_dry_run_stdout_is_byte_stable(labelled_store: Path) -> None:
    entry = '    {\n      "layer": "default/multires/%s",\n      "lat_factor": 1,\n      "lon_factor": 1,\n      "replaces_existing": false\n    }'  # fmt: skip
    assert _multires_stdout(labelled_store, "--dry-run") == (
        '{\n  "dry_run": true,\n  "product": "precip_daily",\n  "group": "default",\n'
        '  "store_uri": "file://<WORK>/mr.zarr",\n  "layers": [\n'
        '    "default/multires/1.0deg",\n    "default/multires/0.5deg"\n  ],\n  "plan": [\n'
        f"{entry % '1.0deg'},\n{entry % '0.5deg'}\n  ]\n}}\n"
    )


@pytest.mark.contract
def test_library_multires_build_returns_frozen_result(labelled_store: Path) -> None:
    import dataclasses

    import firecube

    result_type = getattr(firecube, "MultiresResult", None)
    with firecube.open_product(labelled_store.as_uri(), format="zarr") as p:
        result = p.zarr.multires(group="default")

    assert result_type is not None and isinstance(result, result_type)
    assert (result.product, result.group) == ("precip_daily", "default")
    assert result.store_uri.endswith("/mr.zarr")
    assert result.layers == ("default/multires/1.0deg", "default/multires/0.5deg")
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.group = "x"  # type: ignore[misc]


@pytest.mark.contract
def test_library_multires_dry_run_returns_frozen_plan(labelled_store: Path) -> None:
    import dataclasses

    import firecube
    from firecube._api.zarr import MultiresPlan

    plan_type = getattr(firecube, "MultiresPlan", None)
    with firecube.open_product(labelled_store.as_uri(), format="zarr") as p:
        plan = p.zarr.multires(group="default", dry_run=True)

    assert plan_type is not None and isinstance(plan, plan_type)
    assert isinstance(plan, MultiresPlan)
    assert plan.layers == ("default/multires/1.0deg", "default/multires/0.5deg")
    assert [(e.layer, e.lat_factor, e.lon_factor, e.replaces_existing) for e in plan.plan] == [
        ("default/multires/1.0deg", 1, 1, False),
        ("default/multires/0.5deg", 1, 1, False),
    ]
    assert isinstance(plan.plan, tuple)
    with pytest.raises(dataclasses.FrozenInstanceError):
        plan.group = "x"  # type: ignore[misc]


def _cf_time_store(store: Path, *, nan_time: str) -> tuple[np.ndarray, np.ndarray]:
    """A 16x16 grid with CF-encoded ``pixel_time`` (float64 seconds, ``standard`` calendar).

    ``dur`` is a timedelta64 array and ``val`` a float32 array. Rows 0 to 7 of ``dur`` and
    ``val`` are NaN; ``nan_time`` is ``rows`` (same rows NaN in ``pixel_time``), ``all`` or
    ``none``. Returns the stored ``pixel_time`` and ``val``.
    """
    n = 16
    root = zarr.open_group(store, mode="w", zarr_format=3)
    for name in ("y", "x"):
        coord = root.create_array(name, shape=(n,), dtype="f8", dimension_names=(name,))
        coord[:] = np.arange(n, dtype="f8")
    when = root.create_array("time", shape=(2,), dtype="datetime64[s]", dimension_names=("time",))
    when[:] = np.array(["2026-01-01T00:00:00", "2026-01-01T00:10:00"], "datetime64[s]")
    ramp = np.arange(2 * n * n, dtype="f8").reshape(2, n, n)
    pixel_time, dur, val = 6.3e8 + 3.0 * ramp, 5.0 + ramp, ramp.astype("f4")
    dur[:, :8, :] = val[:, :8, :] = np.nan
    if nan_time != "none":
        pixel_time[:, :8, :] = np.nan
    if nan_time == "all":
        pixel_time[:] = np.nan
    for name, data, attrs in (
        ("pixel_time", pixel_time, {"units": "seconds since 2000-01-01", "calendar": "standard"}),
        ("dur", dur, {"units": "seconds", "dtype": "timedelta64[ns]"}),
        ("val", val, {}),
    ):
        array = root.create_array(
            name,
            shape=data.shape,
            dtype=data.dtype,
            dimension_names=("time", "y", "x"),
            chunks=(1, 8, 8),
            fill_value=float("nan"),
            attributes=cast(Any, attrs),
        )
        array[:] = data
    stamp_label(store, "pn")
    return pixel_time, val


@pytest.mark.parametrize(
    "nan_time", ["rows", "all", "none"], ids=["nat_blocks", "all_nat", "no_nat"]
)
def test_multires_keeps_nat_and_nan_blocks_of_time_and_float_arrays(
    tmp_path: Path, nan_time: str
) -> None:
    """Coarse time blocks without a timestamp are NaT, the layer is labelled proleptic Gregorian.

    The command exits 0, the layer's ``pixel_time`` decodes to datetimes whose values are the
    coarse means of the source seconds, and the base ``pixel_time`` keeps its ``standard`` label.
    """
    store = tmp_path / "x.zarr"
    pixel_time, val = _cf_time_store(store, nan_time=nan_time)

    flags = ["--storage-type", "local", "--storage-driver", "fsspec", "--resolutions", "2"]
    with dask_config_set({"array.chunk-size": "512B"}):
        result = _invoke_multires(
            ["--target", store.as_uri(), "--lat-name", "y", "--lon-name", "x", *flags]
        )

    assert result.exit_code == 0, result.output
    layer = xr.open_zarr(store, group="multires/2.0deg", consolidated=False)
    assert layer["pixel_time"].shape == (2, 8, 8)
    stored = zarr.open_group(store, mode="r")
    assert stored["multires/2.0deg/pixel_time"].attrs["calendar"] == "proleptic_gregorian"
    assert stored["pixel_time"].attrs["calendar"] == "standard"
    blocks = lambda a: a.reshape(2, 8, 2, 8, 2)  # noqa: E731
    with np.errstate(all="ignore"):
        want_time = np.nanmean(blocks(pixel_time), axis=(2, 4))
        want_val = np.nanmean(blocks(val.astype("f8")), axis=(2, 4))
    got_time = layer["pixel_time"].values
    assert got_time.dtype.kind == "M"
    assert np.array_equal(np.isnat(got_time), np.isnan(want_time))
    live = ~np.isnat(got_time)
    assert live.sum() == {"rows": 2 * 4 * 8, "all": 0, "none": 2 * 8 * 8}[nan_time]
    got_seconds = (got_time[live] - np.datetime64("2000-01-01", "ns")) / np.timedelta64(1, "s")
    assert np.allclose(got_seconds, want_time[live], rtol=0, atol=1e-6)
    assert np.array_equal(np.isnat(layer["dur"].values), np.isnan(want_val))
    assert np.array_equal(np.isnan(layer["val"].values), np.isnan(want_val))
    assert np.allclose(layer["val"].values, want_val, equal_nan=True)
