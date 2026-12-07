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

import hashlib
import json
from pathlib import Path
from typing import ClassVar

import numpy as np
import pytest
import xarray as xr
from botocore.exceptions import ClientError
from click.testing import CliRunner, Result

from firecube.cli.main import cli
from firecube.core.filesystem.fsspec_backend import FsspecFilesystem
from firecube.core.storage.uri import StorageUri  # pyright: ignore[reportMissingImports]
from firecube.core.zarr import validation
from firecube.ingestor.registry import loader
from firecube.plugin_sdk import GenericZarrIngestor
from tests.helpers.storage import (
    local_zarr_handle,
    make_local_session,
    make_test_session,
)


def test_staged_write_resume_preserves_cumulative_shape(tmp_path: Path) -> None:
    final_store = tmp_path / "product.zarr"
    temp_store = tmp_path / "temp" / "product.zarr"
    temp_store.parent.mkdir(parents=True, exist_ok=True)

    # Step 1: Create final target with 10 existing timestamps
    ds_old = xr.Dataset(
        {"val": (["timestamp", "x"], np.random.rand(10, 3))},
        coords={"timestamp": np.arange(10), "x": np.arange(3)},
    )
    ds_old.to_zarr(str(final_store), group="G", mode="w")

    # Step 2: Seed temp store from final target
    from firecube.ingestor.runtime.zarr.staged_metadata import seed_staged_store_metadata

    result = seed_staged_store_metadata(
        temp_store_uri=str(temp_store),
        final_target_uri=str(final_store),
        groups=["G"],
        session=make_local_session(str(temp_store)),
    )

    assert result["G"]["seeded"] is True, f"seeding skipped: {result}"
    assert result["G"]["files"] > 0, f"no files seeded: {result}"

    # Step 3: Append 5 new timestamps to temp store using append_time_groups
    from firecube.ingestor.runtime.zarr.append import append_time_groups

    new_ds = xr.Dataset(
        {"val": (["timestamp", "x"], np.random.rand(5, 3))},
        coords={"timestamp": np.arange(10, 15), "x": np.arange(3)},
    )

    append_time_groups(
        store=str(temp_store),
        zarr_store=local_zarr_handle(temp_store),
        session=make_local_session(str(temp_store)),
        resume_zarr_store=local_zarr_handle(final_store, mode="r"),
        group_to_timestamps={"G": list(range(10, 15))},
        dataset_for_batch=lambda g, ts: new_ds,
        resume_existing=True,
    )

    # Step 4: Copy temp -> final via StorageSession.upload_tree()
    make_test_session(tmp_path).upload_tree(
        StorageUri.from_local_path(temp_store),
        StorageUri.from_local_path(final_store),
    )

    # Step 5: Verify final zarr.json has cumulative shape >= 15
    zarr_json_path = final_store / "G" / "val" / "zarr.json"
    assert zarr_json_path.exists(), f"zarr.json missing at {zarr_json_path}"
    meta = json.loads(zarr_json_path.read_text())
    shape0 = meta["shape"][0]
    assert shape0 >= 15, (
        f"Expected cumulative shape[0] >= 15, got {shape0}. "
        "Metadata was overwritten by temp store's smaller shape."
    )


# --- a failed read of an existing group is never "the group does not exist" -------------------


class _ResumeProbe(GenericZarrIngestor):
    """One group ``default`` with one variable ``v``; the source files are NetCDF."""

    PRODUCT_NAME: ClassVar[str] = "resume_probe"
    name = "resume_probe"

    def build_dataset(self, group, items, ctx):
        with xr.open_mfdataset([ctx.materialize(i) for i in items], engine="h5netcdf") as ds:
            return ds.sortby("timestamp").load()


def data_objects(root: Path) -> dict[str, str]:
    """The sha256 of every object under ``root`` outside the control plane."""
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file() and not path.relative_to(root).parts[0].startswith(".firecube")
    }


def _ingest(tmp_path: Path, first_row: int, *options: str) -> Result:
    """Ingest four hourly rows, valued row + 1, starting at ``first_row``, into ``p.zarr``."""
    source = tmp_path / f"rows_{first_row}"
    source.mkdir()
    for row in range(first_row, first_row + 4):
        stamp = np.datetime64("2024-01-01T00:00", "ns") + np.timedelta64(row, "h")
        values = np.full((1, 3, 4), row + 1, dtype="f4")
        xr.Dataset(
            {"v": (("timestamp", "y", "x"), values)}, coords={"timestamp": [stamp]}
        ).to_netcdf(source / f"f{row:03d}.nc", engine="h5netcdf")
    argv = [
        "ingest",
        _ResumeProbe.name,
        "-i",
        source.as_uri(),
        "-t",
        (tmp_path / "p.zarr").as_uri(),
    ]
    argv += ["--product-name", "qs", "--write-mode", "direct", "--option", "no_progress=true"]
    for option in options:
        argv += ["--option", option]
    return CliRunner().invoke(cli, argv)


@pytest.fixture
def stored_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """``p.zarr`` holding rows 0 to 3 of ``default/v``; the plugin is registered."""
    monkeypatch.setattr(loader, "_LOADED", True)
    monkeypatch.setitem(loader.AVAILABLE_INGESTORS, _ResumeProbe.name, _ResumeProbe)
    assert _ingest(tmp_path, 0).exit_code == 0
    return tmp_path / "p.zarr"


_READ_FAULTS = {
    "FileNotFoundError": FileNotFoundError("missing (injected)"),
    "KeyError": KeyError("shape"),
    "OSError": OSError(104, "Connection reset by peer (injected)"),
    "TimeoutError": TimeoutError("read timed out (injected)"),
    "PermissionError": PermissionError(13, "Access Denied (injected)"),
    "ClientError": ClientError({"Error": {"Code": "SlowDown", "Message": "injected"}}, "GetObject"),
    "ValueError": ValueError("truncated zarr.json (injected)"),
}


def _fail_first_read_of_v(monkeypatch: pytest.MonkeyPatch, fault: Exception) -> list[str]:
    """Make the first read of the grid of ``default/v`` raise ``fault``; the list records the hit."""
    real, hits = validation.read_chunk_grid_from_handle, []

    def read_once_wrongly(handle, path, *args, **kwargs):
        if path == "default/v" and not hits:
            hits.append(path)
            raise fault
        return real(handle, path, *args, **kwargs)

    monkeypatch.setattr(validation, "read_chunk_grid_from_handle", read_once_wrongly)
    return hits


@pytest.mark.parametrize("flag", ["resume_existing", "force_reingest"])
@pytest.mark.parametrize("fault", [*_READ_FAULTS, "ListDenied"])
def test_a_failed_read_of_an_existing_group_stops_the_run_and_touches_no_data_object(
    stored_rows: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str, fault: str
) -> None:
    """A false "not found" or a transient error must not become "create the group": rows 0 to 3 stay.

    ``ListDenied`` is a false "not found" whose recovery listing of the group is refused: the
    refusal must stop the run too, not read as an empty group.
    """
    before = data_objects(stored_rows)
    hits = _fail_first_read_of_v(monkeypatch, _READ_FAULTS.get(fault, FileNotFoundError("gone")))
    if fault == "ListDenied":
        real_find = FsspecFilesystem.find

        def find_refused(self, uri, **kwargs):
            if str(getattr(uri, "path", uri)).rstrip("/").endswith("/p.zarr/default"):
                raise PermissionError(13, "ListObjectsV2 Access Denied (injected)")
            return real_find(self, uri, **kwargs)

        monkeypatch.setattr(FsspecFilesystem, "find", find_refused)

    result = _ingest(tmp_path, 4, f"{flag}=true")

    assert hits == ["default/v"], "the injected fault was not reached"
    assert result.exit_code != 0, "exit 0: rows 0 to 3 were replaced by rows 4 to 7"
    assert data_objects(stored_rows) == before, "a failed read changed a data object"


@pytest.mark.parametrize("flag", ["resume_existing", "force_reingest"])
def test_a_group_with_keys_but_without_the_primary_array_is_refused_untouched(
    stored_rows: Path, tmp_path: Path, flag: str
) -> None:
    """``default`` lost every metadata document but still holds its chunks: it is not a fresh group."""
    for document in (stored_rows / "default").rglob("zarr.json"):
        document.unlink()
    before = data_objects(stored_rows)
    assert any(key.startswith("default/v/c/") for key in before), "no chunk key is left to protect"

    result = _ingest(tmp_path, 4, f"{flag}=true")

    assert result.exit_code != 0, "exit 0: the group was restarted over its orphaned chunks"
    assert data_objects(stored_rows) == before


@pytest.mark.parametrize("flag", ["resume_existing", "force_reingest"])
def test_a_truly_missing_group_is_still_created_on_a_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str
) -> None:
    monkeypatch.setattr(loader, "_LOADED", True)
    monkeypatch.setitem(loader.AVAILABLE_INGESTORS, _ResumeProbe.name, _ResumeProbe)
    _fail_first_read_of_v(monkeypatch, _READ_FAULTS["FileNotFoundError"])

    result = _ingest(tmp_path, 0, f"{flag}=true")

    assert result.exit_code == 0, result.output
    assert xr.open_zarr(tmp_path / "p.zarr", group="default", consolidated=False)["v"].shape[0] == 4
