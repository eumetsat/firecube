# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import dataclasses
import json
import logging
import warnings
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar, cast

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner, Result
from zarr.storage import LocalStore

from firecube.cli._stale_image import warn_if_consolidated_image_is_stale
from firecube.cli.main import cli
from firecube.core.config import StorageConfig
from firecube.core.controlplane.types import SpanCoverage
from firecube.core.filesystem.store_factory import create_zarr_store
from firecube.ingestor.errors import AppendOverwriteRefused
from firecube.ingestor.registry import loader as _loader
from firecube.ingestor.runtime.zarr.append_failure import TouchedSlots, repair_failed_group
from firecube.ingestor.runtime.zarr.append_services import AppendResumeService, AppendTimestampState
from firecube.ingestor.runtime.zarr.stale_image import run_left_consolidated_image_stale
from firecube.ingestor.runtime.zarr.write import (
    _preflight_compare_static_vars,
    write_dataset_to_zarr,
)
from firecube.plugin_sdk import (
    GenericZarrIngestor,
    PipelineBatch,
    PipelineResult,
    PluginContext,
    register_ingestor,
)
from tests.helpers.storage import make_local_session

pytestmark = pytest.mark.unit


def _storage_config() -> StorageConfig:
    return StorageConfig(storage_type="local", storage_driver="fsspec")


def _service_kwargs(store_path: Path) -> dict[str, Any]:
    return {
        "read_source_uri": store_path.as_uri(),
        "resume_existing": True,
        "append_dim": "timestamp",
        "chunk_shape": None,
        "shard_shape": None,
        "sharding": False,
        "logger": logging.getLogger("test-v2-f12-use-consolidated-false"),
        "state_var_name": "firecube_timestamp_state",
        "storage_config": _storage_config(),
    }


def _handle(store_path: Path, mode: str = "a"):
    return create_zarr_store(
        uri=str(store_path),
        storage_config=_storage_config(),
        mode=mode,
    )


def _times(periods: int = 5) -> np.ndarray:
    offsets = np.arange(periods).astype("timedelta64[h]")
    return np.datetime64("2024-01-01T00:00:00", "ns") + offsets


def _dataset(times: np.ndarray, values: np.ndarray | None = None) -> xr.Dataset:
    data = np.arange(times.size, dtype=np.int32) if values is None else values
    return xr.Dataset(
        {
            "value": (("timestamp",), data),
            "firecube_timestamp_state": (
                ("timestamp",),
                np.ones(times.size, dtype=np.uint8),
            ),
        },
        coords={"timestamp": times},
    )


def _write_stale_consolidated_store(store_path: Path, times: np.ndarray) -> None:
    initial = xr.Dataset(
        {"value": (("timestamp",), np.arange(times.size, dtype=np.int32))},
        coords={"timestamp": times},
    )

    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message="Consolidated metadata is currently not part in the Zarr format 3 specification",
        )
        initial.to_zarr(
            str(store_path),
            group="default",
            mode="w",
            zarr_format=3,
            consolidated=False,
            safe_chunks=False,
        )
        zarr.consolidate_metadata(str(store_path))

    group = cast(
        Any,
        zarr.open_group(str(store_path), mode="r+", zarr_format=3, use_consolidated=False)[  # type: ignore[index]
            "default"
        ],
    )
    state = group.create_array(
        "firecube_timestamp_state",
        shape=times.shape,
        chunks=(max(int(times.size), 1),),
        dtype=np.uint8,
        dimension_names=("timestamp",),
    )
    state[:] = np.ones(times.shape, dtype=np.uint8)


def test_classify_with_stale_consolidated_metadata(tmp_path: Path) -> None:
    """classify must bypass stale consolidated metadata for append state."""
    store_path = tmp_path / "f12-classify-stale.zarr"
    times = _times()
    _write_stale_consolidated_store(store_path, times)

    result = AppendResumeService(**_service_kwargs(store_path)).classify_dataset(
        ds=_dataset(times),
        group="default",
    )

    assert result.mode == "region_overwrite"
    assert result.overwrite_slice == slice(0, int(times.size))
    assert result.new_values == []


def test_write_mode_r_plus_with_stale_consolidated(tmp_path: Path) -> None:
    """region writes must open r+ groups without consolidated metadata."""
    store_path = tmp_path / "f12-write-stale.zarr"
    times = _times()
    _write_stale_consolidated_store(store_path, times)

    replacement = np.arange(100, 103, dtype=np.int32)
    region = slice(1, 4)
    write_dataset_to_zarr(
        _dataset(times[region], values=replacement),
        zarr_store=_handle(store_path, mode="a"),
        group="default",
        region=region,
        time_dim="timestamp",
    )

    group = zarr.open_group(str(store_path), mode="r", zarr_format=3, use_consolidated=False)[  # type: ignore[index]
        "default"
    ]
    values = np.asarray(group["value"][:])  # type: ignore[index]
    state = np.asarray(group["firecube_timestamp_state"][:])  # type: ignore[index]

    expected = np.arange(times.size, dtype=np.int32)
    expected[region] = replacement
    np.testing.assert_array_equal(values, expected)
    np.testing.assert_array_equal(state, np.ones(times.shape, dtype=np.uint8))


def test_zarr_group_has_array_ignores_stale_consolidated_metadata(tmp_path: Path) -> None:
    """probe: the state array added after consolidation must still be found."""
    from firecube.core.controlplane.deletion import _zarr_group_has_array

    store_path = tmp_path / "f12-has-array-stale.zarr"
    _write_stale_consolidated_store(store_path, _times())

    assert _zarr_group_has_array(
        store_uri=str(store_path),
        group="default",
        array_name="firecube_timestamp_state",
        storage_config=_storage_config(),
    )
    assert not _zarr_group_has_array(
        store_uri=str(store_path),
        group="default",
        array_name="no_such_array",
        storage_config=_storage_config(),
    )


def test_region_nan_fill_ignores_stale_consolidated_metadata(tmp_path: Path) -> None:
    """fill: slots and state are filled on a store with stale consolidated metadata."""
    from firecube.core.controlplane.deletion import delete_span_via_region_nan_fill

    store_path = tmp_path / "f12-nan-fill-stale.zarr"
    times = _times()
    _write_stale_consolidated_store(store_path, times)

    delete_span_via_region_nan_fill(
        str(store_path),
        "default",
        [1, 2, 3],
        _storage_config(),
        time_dim_name="timestamp",
    )

    group = zarr.open_group(str(store_path), mode="r", zarr_format=3, use_consolidated=False)[  # type: ignore[index]
        "default"
    ]
    value_array = cast(Any, group["value"])  # type: ignore[index]
    values = np.asarray(value_array[:])
    state = np.asarray(group["firecube_timestamp_state"][:])  # type: ignore[index]

    expected = np.arange(times.size, dtype=np.int32)
    expected[1:4] = value_array.fill_value
    np.testing.assert_array_equal(values, expected)
    expected_state = np.ones(times.shape, dtype=np.uint8)
    expected_state[1:4] = 2
    np.testing.assert_array_equal(state, expected_state)


def _grown_under_snapshot(store_path: Path, shards: tuple[int, ...] | None = None) -> None:
    """Consolidate a 2-slot ``default/value``, then grow it to 4 without refreshing."""
    root = zarr.open_group(str(store_path), mode="w", zarr_format=3)
    root.create_array("default/value", shape=(2,), chunks=(1,), shards=shards, dtype="i4")
    zarr.consolidate_metadata(str(store_path))
    live = zarr.open_group(str(store_path), mode="r+", zarr_format=3, use_consolidated=False)
    cast(Any, live["default/value"]).resize((4,))


def _resume_cursor(service: AppendResumeService, store: object) -> int:
    ts_state = AppendTimestampState("firecube_timestamp_state", time_dim_name="timestamp")
    service.prepare_write(
        ds=ts_state.attach(_dataset(_times(2)), append_dim="timestamp"),
        group="default",
        store=store,
        write_target_uri=None,
        arrays_for_group=None,
        ts_state=ts_state,
    )
    return service.write_cursor


def test_resume_cursor_from_store_object_reads_live_shape(tmp_path: Path) -> None:
    """A store object whose array grew under a root snapshot resumes at the live length."""
    store_path = tmp_path / "cursor-store.zarr"
    _grown_under_snapshot(store_path)
    kwargs = {**_service_kwargs(store_path), "read_source_uri": None}

    cursor = _resume_cursor(AppendResumeService(**kwargs), LocalStore(str(store_path)))

    assert cursor == 4


@pytest.mark.parametrize("shards", [None, (2,)], ids=["unsharded", "sharded"])
def test_resume_cursor_from_source_uri_reads_live_shape(
    tmp_path: Path, shards: tuple[int, ...] | None
) -> None:
    """A storage-URI source whose array grew under a root snapshot resumes at the live length."""
    store_path = tmp_path / "cursor-uri.zarr"
    _grown_under_snapshot(store_path, shards)
    kwargs = {**_service_kwargs(store_path), "sharding": shards is not None}

    cursor = _resume_cursor(AppendResumeService(**kwargs), LocalStore(str(store_path)))

    assert cursor == 4


# A child group reached as ``root["default"]`` reads its own consolidated image, which an
# outside tool leaves older than the arrays. The tests below put such an image on ``default``.


def _stale_group_image(store: Path, *, rows: int | None = None, drop: tuple[str, ...] = ()) -> None:
    """Give ``default`` an image of its own that is older than its arrays.

    The image lists time arrays ``rows`` long, when given, and lacks the ``drop`` arrays.
    """
    zarr.consolidate_metadata(str(store), path="default")
    document = store / "default" / "zarr.json"
    content = json.loads(document.read_text())
    entries = content["consolidated_metadata"]["metadata"]
    for name in drop:
        del entries[name]
    for entry in entries.values():
        if rows is not None and entry["dimension_names"][0] == "timestamp":
            entry["shape"][0] = rows
    document.write_text(json.dumps(content))


def _store_with_group_image(
    store: Path, *, rows: int = 5, image_rows: int | None = None, drop: tuple[str, ...] = ()
) -> None:
    """A ``rows``-row group ``default`` under a stale image (see ``_stale_group_image``)."""
    dataset = _dataset(_times(rows)).assign(static=("x", np.arange(3.0)))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        dataset.to_zarr(str(store), group="default", mode="w", zarr_format=3, consolidated=False)
        _stale_group_image(store, rows=image_rows, drop=drop)


def _live(store: Path, name: str) -> np.ndarray:
    return np.asarray(zarr.open_array(store, path=f"default/{name}", mode="r")[...])


class _HourlyPlugin(GenericZarrIngestor):
    PRODUCT_NAME: ClassVar[str] = "group_image_product"

    def build_dataset(self, group: str, items: list[Any], ctx: PluginContext) -> xr.Dataset | None:
        _ = group
        if not items:
            return None
        frames = [xr.open_dataset(ctx.materialize(i), engine="h5netcdf").load() for i in items]
        return xr.concat(frames, dim="timestamp").sortby("timestamp")


@pytest.fixture
def hourly_plugin() -> Iterator[None]:
    saved, loaded = dict(_loader.AVAILABLE_INGESTORS), _loader._LOADED
    _loader._LOADED = False
    _loader.AVAILABLE_INGESTORS.clear()
    register_ingestor("group_image_plugin")(_HourlyPlugin)
    try:
        yield
    finally:
        _loader._LOADED = loaded
        _loader.AVAILABLE_INGESTORS.clear()
        _loader.AVAILABLE_INGESTORS.update(saved)


def _hours(base: Path, name: str, first: int, count: int, *, w: bool = False) -> Path:
    """One NetCDF file per hour ``first`` .. ``first + count - 1``, variable ``v`` and, with ``w``, ``w``."""
    directory = base / name
    directory.mkdir()
    for hour in range(first, first + count):
        values = np.full((1, 3, 4), hour + 1, dtype="f4")
        variables: dict[str, Any] = {"v": (("timestamp", "y", "x"), values)}
        if w:
            variables["w"] = (("timestamp", "y", "x"), values * 2)
        stamp = np.datetime64("2024-01-01T00", "ns") + np.timedelta64(hour, "h")
        xr.Dataset(variables, coords={"timestamp": [stamp]}).to_netcdf(
            directory / f"f{hour:03d}.nc", engine="h5netcdf"
        )
    return directory


def _fc(*args: str, code: int | None = 0) -> Result:
    result = CliRunner().invoke(cli, list(args))
    assert code is None or result.exit_code == code, result.output[-1500:]
    return result


def _ingest(source: Path, store: Path, *, resume: bool = False, code: int | None = 0) -> Result:
    args = ["ingest", "group_image_plugin", "-i", source.as_uri(), "-t", store.as_uri()]
    args += ["--product-name", "qs", "-w", "direct"]
    return _fc(*args, *(["--option", "resume_existing=true"] if resume else []), code=code)


def _run_ids(store: Path) -> list[str]:
    runs = json.loads(_fc("chunks", "runs", "list", "-t", store.as_uri(), "-f", "json").output)
    return [run["run_id"] for run in sorted(runs, key=lambda run: run["started_at"])]


def _delete_span(store: Path, run_id: str, *flags: str, code: int | None = 0) -> Result:
    args = ["chunks", "delete-span", "-t", store.as_uri(), "--run-id", run_id, *flags]
    return _fc(*args, "--yes-i-really-mean-it", code=code)


@pytest.mark.usefixtures("hourly_plugin")
def test_refill_of_deleted_rows_does_not_duplicate_timestamps(tmp_path: Path) -> None:
    """Sites: classify_dataset and its readers. A stale image makes the refill append rows 12-15 again."""
    first, second, third = (_hours(tmp_path, n, s, 4) for n, s in (("a", 0), ("b", 4), ("c", 8)))
    store = tmp_path / "t.zarr"
    for index, source in enumerate((first, second, third)):
        _ingest(source, store, resume=index > 0)
    _delete_span(store, _run_ids(store)[1])
    _stale_group_image(store, rows=4)

    _ingest(second, store, resume=True)

    assert _live(store, "timestamp").tolist() == list(range(12)), "time axis grew or repeats"
    assert _live(store, "firecube_timestamp_state").tolist() == [1] * 12, "rows 4-7 not refilled"
    assert not np.isnan(_live(store, "v")).any()


@pytest.mark.usefixtures("hourly_plugin")
def test_out_of_order_backfill_is_refused_under_a_group_image(tmp_path: Path) -> None:
    """Site: append_order._maximum. A stale image hides the stored maximum, hour 11, from the order check."""
    first, gap, back = (
        _hours(tmp_path, n, s, c) for n, s, c in (("a", 0, 4), ("g", 8, 4), ("b", 5, 1))
    )
    store = tmp_path / "t.zarr"
    _ingest(first, store)
    _ingest(gap, store, resume=True)
    _stale_group_image(store, rows=4)

    refused = _ingest(back, store, resume=True, code=None)

    assert refused.exit_code != 0, "a timestamp older than the stored maximum was accepted"
    assert _live(store, "timestamp").tolist() == [0, 1, 2, 3, 8, 9, 10, 11]


@pytest.mark.usefixtures("hourly_plugin")
def test_delete_span_after_growth_uses_the_live_shape(tmp_path: Path) -> None:
    """Site: delete_span_via_region_nan_fill. A stale image refuses the span as past a length of 4."""
    first, second = _hours(tmp_path, "a", 0, 4), _hours(tmp_path, "b", 4, 4)
    store = tmp_path / "t.zarr"
    _ingest(first, store)
    _ingest(second, store, resume=True)
    _stale_group_image(store, rows=4)

    _delete_span(store, _run_ids(store)[1])

    assert _live(store, "firecube_timestamp_state").tolist() == [1, 1, 1, 1, 2, 2, 2, 2]
    assert np.isnan(_live(store, "v")[4:]).all()


@pytest.mark.usefixtures("hourly_plugin")
def test_delete_span_finds_the_state_array_the_group_image_lacks(tmp_path: Path) -> None:
    """Site: deletion._zarr_group_has_array. Without the state array the span goes by chunk keys and
    ``--force`` also deletes rows 6-7 of the other run that share its chunk."""
    first, early, late = (
        _hours(tmp_path, n, s, c) for n, s, c in (("a", 0, 4), ("b", 4, 2), ("c", 6, 2))
    )
    store = tmp_path / "t.zarr"
    _ingest(first, store)
    _ingest(early, store, resume=True)
    _ingest(late, store, resume=True)
    _stale_group_image(store, drop=("firecube_timestamp_state",))
    run_id = _run_ids(store)[1]

    if _delete_span(store, run_id, code=None).exit_code:  # the refusal says to rerun with --force
        _delete_span(store, run_id, "--force")

    assert _live(store, "firecube_timestamp_state").tolist() == [1, 1, 1, 1, 2, 2, 1, 1]
    assert np.nanmean(_live(store, "v")[6:], axis=(1, 2)).tolist() == [7.0, 8.0]


@pytest.mark.usefixtures("hourly_plugin")
def test_adopted_store_with_a_group_image_accepts_appends(tmp_path: Path) -> None:
    """Site: classify_dataset. A group image written by xarray makes every append of an adopted store
    fail with state_array_missing, though the state array exists after the first attempt."""
    first, second = _hours(tmp_path, "a", 0, 4), _hours(tmp_path, "b", 4, 4)
    store = tmp_path / "ext.zarr"
    zarr.open_group(store, mode="w", zarr_format=3)
    frames = xr.open_mfdataset(sorted(first.glob("*.nc")), combine="nested", concat_dim="timestamp")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        frames.load().to_zarr(store / "default", mode="w", consolidated=True, zarr_format=3)
    assert json.loads((store / "default" / "zarr.json").read_text())["consolidated_metadata"]
    _fc("adopt", "-t", store.as_uri(), "--product-name", "qs", "--yes-i-really-mean-it")

    _ingest(second, store, resume=True)

    assert _live(store, "timestamp").shape == (8,)


@pytest.mark.usefixtures("hourly_plugin")
def test_schema_check_sees_the_array_the_group_image_lacks(tmp_path: Path) -> None:
    """Site: schema.validate_existing_time_array_schema. A valid v+w batch is refused as extra_incoming_variable."""
    first, second = _hours(tmp_path, "a", 0, 4, w=True), _hours(tmp_path, "b", 4, 4, w=True)
    store = tmp_path / "t.zarr"
    _ingest(first, store)
    _stale_group_image(store, drop=("w",))

    _ingest(second, store, resume=True)

    assert _live(store, "w").shape[0] == 8


def test_static_var_preflight_sees_the_variable_the_group_image_lacks(tmp_path: Path) -> None:
    """Site: write._preflight_compare_static_vars. The stale image lacks ``static``, so an equal
    static variable is refused as new on append."""
    store = tmp_path / "static.zarr"
    _store_with_group_image(store, drop=("static",))

    _preflight_compare_static_vars(
        _dataset(_times()).assign(static=("x", np.arange(3.0))),
        preflight_compare_zarr_store=_handle(store, mode="r"),
        group="default",
        time_dim="timestamp",
        force_reingest=False,
        zarr_format=3,
    )


def test_region_write_reads_the_live_time_coordinate_and_writes_state(tmp_path: Path) -> None:
    """Site: write_dataset_to_zarr, r+ handle. A stale image 3 rows long makes the region 3..5 read
    as empty, a false time_coord_mismatch. The state of the region goes back to 1 on the live handle."""
    store = tmp_path / "region.zarr"
    _store_with_group_image(store, image_rows=3)
    zarr.open_array(store, path="default/firecube_timestamp_state", mode="r+")[3:5] = 3
    region, replacement = slice(3, 5), np.array([100, 101], dtype=np.int32)

    try:
        write_dataset_to_zarr(
            _dataset(_times()[region], values=replacement),
            zarr_store=_handle(store),
            group="default",
            region=region,
            time_dim="timestamp",
        )
    except AppendOverwriteRefused as refused:
        pytest.fail(f"false {refused.reason}: the region was read through the stale image")

    assert _live(store, "value")[region].tolist() == [100, 101]
    assert _live(store, "firecube_timestamp_state").tolist() == [1] * 5


def test_skip_set_sees_the_state_array_the_group_image_lacks(tmp_path: Path) -> None:
    """Site: compute_state_aware_skip_set. Without the state array in the image the skip set raises state_array_missing."""
    store = tmp_path / "skip.zarr"
    _store_with_group_image(store, drop=("firecube_timestamp_state",))

    skipped = AppendResumeService(**_service_kwargs(store)).compute_state_aware_skip_set(
        ds=_dataset(_times()), group="default"
    )

    assert len(skipped) == 5


def test_failed_batch_repair_truncates_the_live_arrays(tmp_path: Path) -> None:
    """Site: repair_failed_group. The stale image is 2 rows long, so no array looks longer than the
    cursor 3 and the 5 live rows of the failed batch stay."""
    store = tmp_path / "repair.zarr"
    _store_with_group_image(store, image_rows=2)

    outcome = repair_failed_group(
        zarr_store=_handle(store),
        group="default",
        append_dim="timestamp",
        state_var_name="firecube_timestamp_state",
        touched=TouchedSlots(group="default", batch_start_cursor=3),
        logger=logging.getLogger("test-group-image-repair"),
    )

    assert (outcome.error, outcome.truncated_to) == (None, 3)
    assert [
        _live(store, n).shape[0] for n in ("timestamp", "value", "firecube_timestamp_state")
    ] == [3, 3, 3]


def test_adopt_names_a_group_image_in_one_line_and_removes_nothing(tmp_path: Path) -> None:
    """Adopt keeps the image of `default`, so it says so once; it writes no Zarr document."""
    store = tmp_path / "ext.zarr"
    _store_with_group_image(store)
    documents = {p.relative_to(store): p.read_bytes() for p in store.rglob("zarr.json")}

    result = _fc("adopt", "-t", store.as_uri(), "--product-name", "p", "--yes-i-really-mean-it")

    notices = [line for line in result.output.splitlines() if "consolidated" in line.lower()]
    assert len(notices) == 1 and "default" in notices[0], result.output
    assert {p.relative_to(store): p.read_bytes() for p in store.rglob("zarr.json")} == documents


def test_adopt_help_says_the_group_image_warning_comes_when_adopt_enrolls_the_store() -> None:
    """A repeat adopt on a product prints no such warning, so the help must not promise it unqualified."""
    paragraphs = [" ".join(p.split()) for p in _fc("adopt", "--help").output.split("\n\n")]

    warning = [p for p in paragraphs if "names the group" in p]
    assert len(warning) == 1, paragraphs
    assert "enrolls the store" in warning[0], warning[0]


@pytest.mark.parametrize(
    ("image", "stale"),
    [(None, False), ("root", True), ("group", True)],
    ids=["none", "root", "group"],
)
def test_a_run_that_grew_arrays_beside_a_consolidated_image_is_flagged_stale(
    tmp_path: Path, image: str | None, stale: bool
) -> None:
    """The flag behind the stale-image warning is set for an image on the root or on a child group."""
    store = tmp_path / "p.zarr"
    if image == "group":
        _store_with_group_image(store)
    else:
        _dataset(_times()).to_zarr(
            str(store), group="default", mode="w", zarr_format=3, consolidated=image == "root"
        )
    batch = PipelineBatch(batch_id="b0", data_path=tmp_path, groups=["default"])
    grew = PipelineResult(batch=batch, metrics={"zarr": {"arrays_grew": True}})
    output = make_local_session(str(store))
    ctx = SimpleNamespace(output_format="zarr", storage=SimpleNamespace(output=output))

    assert run_left_consolidated_image_stale(cast(Any, ctx), [grew]) is stale


def _coverage_entry(group: str, shape: str) -> dict[str, Any]:
    """A coverage entry as the engine builds it: DirectZarr from ``SpanCoverage``, GenericZarr by the append services."""
    if shape == "generic_zarr":
        return {
            "group": group,
            "arrays": ["value"],
            "time_index_ranges": [[0, 5]],
            "aligned": True,
            "state_array": f"{group}/firecube_timestamp_state",
            "state_deleted_value": 2,
            "time_min": None,
            "time_max": None,
            "time_dim_name": "timestamp",
        }
    return dataclasses.asdict(
        SpanCoverage(group=group, arrays=["value"], time_index_ranges=[[0, 5]])
    )


@pytest.mark.parametrize("shape", ["direct_zarr", "generic_zarr"])
def test_a_current_image_in_an_untouched_group_is_not_flagged_stale(
    tmp_path: Path, shape: str
) -> None:
    """The scan covers the root and the groups the result's coverage names, not every group of the batch."""
    store = tmp_path / "p.zarr"
    for group in ("obs", "side"):
        _dataset(_times()).to_zarr(
            str(store), group=group, mode="a", zarr_format=3, consolidated=False
        )
    zarr.consolidate_metadata(str(store), path="side")
    batch = PipelineBatch(batch_id="b0", data_path=tmp_path, groups=["obs", "side"])
    metrics = {"zarr": {"arrays_grew": True}, "coverage": [_coverage_entry("obs", shape)]}
    grew = PipelineResult(batch=batch, metrics=metrics)
    output = make_local_session(str(store))
    ctx = SimpleNamespace(output_format="zarr", storage=SimpleNamespace(output=output))

    assert run_left_consolidated_image_stale(cast(Any, ctx), [grew]) is False


def test_rendered_warning_names_the_refresh_command_with_the_target(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Guard: the operator is told which command refreshes the image, and of which store."""
    result = cast(Any, SimpleNamespace(metrics={"zarr": {"stale_consolidated_image": True}}))

    with caplog.at_level(logging.WARNING, logger="firecube.cli"):
        assert warn_if_consolidated_image_is_stale(result, "file:///data/p.zarr")

    assert "firecube zarr metadata consolidate --target file:///data/p.zarr" in caplog.text
