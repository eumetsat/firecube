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
import os
import zipfile
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner

import firecube
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager
from tests.helpers.storage import make_test_binding


def _invoke_create(args: list[str]):
    return CliRunner().invoke(cli, ["archive", "create", *args])


def test_create_rejects_storage_type_source_uri_mismatch() -> None:
    result = _invoke_create(
        [
            "--target",
            "file:///tmp/x.zarr",
            "--archive",
            "file:///tmp/x.tgm",
            "--storage-type",
            "s3",
            "--storage-driver",
            "fsspec",
        ]
    )

    assert result.exit_code == 2
    assert "incompatible" in result.output
    assert "Traceback" not in result.output


@pytest.mark.contract
def test_create_writes_nothing_for_a_refused_archive_uri(
    tmp_path: Path, tmp_local_zarr: Path, monkeypatch: pytest.MonkeyPatch
):
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    args = ["--target", f"file://{tmp_local_zarr}", "--archive", f"FILE://{tmp_path}/out.tgm"]

    def snapshot() -> dict[str, bytes | None]:
        return {
            str(p): p.read_bytes() if p.is_file() else None for p in sorted(tmp_path.rglob("*"))
        }

    before = snapshot()
    result = CliRunner().invoke(cli, ["archive", "create", *args])
    assert snapshot() == before
    assert os.listdir(cwd) == []
    assert result.exit_code == 2
    assert "URI scheme must be lowercase (file:// or s3://)" in result.output
    assert not (tmp_path / "out.tgm").exists()


@pytest.mark.contract
def test_create_rejects_bare_archive_path() -> None:
    result = _invoke_create(
        [
            "--target",
            "file:///tmp/x.zarr",
            "--archive",
            "/tmp/foo.tgm",
            "--dry-run",
        ]
    )

    assert result.exit_code == 2
    assert "URI scheme required (file:// or s3://). Did you mean file:///tmp/foo.tgm?" in (
        result.output
    )
    assert "Traceback" not in result.output
    assert "[dry-run] Would archive" not in result.output


def test_create_rejects_remote_tgm_archive() -> None:
    result = _invoke_create(
        [
            "--target",
            "file:///tmp/x.zarr",
            "--archive",
            "s3://bucket/x.tgm",
            "--storage-type",
            "local",
            "--storage-driver",
            "fsspec",
        ]
    )

    assert result.exit_code != 0
    assert "Remote artifacts not yet supported" in result.output
    assert "Traceback" not in result.output


def test_create_resolves_file_uri_archive(tmp_path: Path, monkeypatch) -> None:
    seen: dict[str, str] = {}

    def fake_zarr_to_tgm(source: str, target: str, **kwargs):
        seen["source"] = source
        seen["target"] = target
        return {
            "target": target,
            "groups": [],
            "variables": [],
            "file_size_bytes": 0,
            "compression": kwargs["compression"],
        }

    import firecube.core.archive.tensogram.converter as converter

    monkeypatch.setattr(converter, "zarr_to_tgm", fake_zarr_to_tgm)

    archive_path = tmp_path / "archive.tgm"
    zarr.open_group(str(tmp_path / "x.zarr"), mode="w")
    result = _invoke_create(
        [
            "--target",
            (tmp_path / "x.zarr").as_uri(),
            "--archive",
            f"file://{archive_path}",
            "--storage-type",
            "local",
            "--storage-driver",
            "fsspec",
            "--archive-format",
            "tensogram",
        ]
    )

    assert result.exit_code == 0, result.output
    assert seen["target"] == str(archive_path)


@pytest.mark.contract
def test_create_dry_run_refuses_zip_only_options_as_the_real_run_does(tmp_path: Path) -> None:
    store = tmp_path / "s.zarr"
    zarr.open_group(str(store), mode="w").create_array("a", shape=(3,), dtype="f8")
    adopt = ["adopt", "--target", store.as_uri(), "--product-name", "LBL"]
    assert CliRunner().invoke(cli, [*adopt, "--yes-i-really-mean-it"]).exit_code == 0
    archive = tmp_path / "a.zip"
    args = ["--target", store.as_uri(), "--archive", archive.as_uri(), "--archive-format", "zip"]
    args += ["--group", "F024"]
    files = lambda: {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}  # noqa: E731
    before = files()

    real = _invoke_create(args)
    dry = _invoke_create([*args, "--dry-run"])

    assert real.exit_code != 0 and "Zip archive does not support" in real.output
    assert dry.exit_code == real.exit_code, dry.output
    assert "Zip archive does not support" in dry.output
    assert "[dry-run] Would archive" not in dry.output
    assert files() == before and not archive.exists()


def test_create_refuses_a_360_day_time_coordinate_and_records_the_run_failed(
    tmp_path: Path,
) -> None:
    src = tmp_path / "product.zarr"
    times = xr.date_range("2020-01-01", periods=5, freq="D", calendar="360_day", use_cftime=True)
    xr.Dataset({"FWI": (["time"], np.arange(5, dtype="float32"))}, coords={"time": times}).to_zarr(
        src
    )
    manager = ChunkManager(binding=make_test_binding(tmp_path), workspace=tmp_path)
    try:
        seed = {"product": "product.zarr", "run_id": "seed", "output_path": str(src), "output_format": "zarr", "size": 0, "meta": {}}  # fmt: skip
        manager.record_run_started(**seed)
        manager.record_run_terminal(**seed, status="complete")
    finally:
        manager.close()
    args = ["--target", src.as_uri(), "--archive", (tmp_path / "out.tgm").as_uri()]
    args += ["--storage-type", "local", "--storage-driver", "fsspec"]
    args += ["--archive-format", "tensogram"]
    env = {"FIRECUBE_STORAGE_TYPE": "local", "FIRECUBE_TARGET_PATH": str(tmp_path)}

    result = CliRunner().invoke(cli, ["archive", "create", *args], env=env)

    assert result.exit_code != 0, result.output
    assert "Cannot archive time coordinate 'time': calendar='360_day' is not Gregorian-like" in (
        result.output
    )
    assert "Traceback" not in result.output
    events = "".join(p.read_text() for p in (src / ".firecube" / "runs").glob("archive-create-*/*"))
    assert "maintenance_failed" in events


def _adopted_store(tmp_path: Path) -> Path:
    store = tmp_path / "p.zarr"
    data = {"temp": (("time", "x"), np.arange(12.0).reshape(4, 3))}
    xr.Dataset(data).to_zarr(store, zarr_format=3, encoding={"temp": {"chunks": (1, 3)}})
    adopt = ["adopt", "--target", store.as_uri(), "--product-name", "p.zarr"]
    assert CliRunner().invoke(cli, [*adopt, "--yes-i-really-mean-it"]).exit_code == 0
    return store


def _create(store: Path, archive: Path, *options: str):
    return _invoke_create(["--target", store.as_uri(), "--archive", archive.as_uri(), *options])


def _snapshot_of(result) -> str:
    return result.output.split("Snapshot: ")[1].split()[0]


def _tree(root: Path) -> dict[str, bytes]:
    paths = sorted(p for p in root.rglob("*") if p.is_file())
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in paths}


@pytest.mark.contract
def test_create_defaults_to_a_zip_archive_and_prints_no_deprecation_warning(tmp_path: Path) -> None:
    result = _create(_adopted_store(tmp_path), tmp_path / "a.zip")

    assert result.exit_code == 0, result.output
    assert zipfile.is_zipfile(tmp_path / "a.zip")
    assert "deprecated" not in result.stderr


@pytest.mark.contract
def test_create_tensogram_warns_once_naming_v0_2_0_and_still_writes_a_restorable_tgm(
    tmp_path: Path,
) -> None:
    result = _create(_adopted_store(tmp_path), tmp_path / "a.tgm", "--archive-format", "tensogram")
    restored = tmp_path / "r.zarr"
    restore = ["archive", "restore", "--archive", (tmp_path / "a.tgm").as_uri()]
    back = CliRunner().invoke(cli, [*restore, "--target", restored.as_uri()])

    assert result.exit_code == 0 and back.exit_code == 0, (result.output, back.output)
    assert (result.stderr.count("deprecated"), result.stderr.count("v0.2.0")) == (1, 1)
    assert "v0.2.0" not in result.stdout
    values = xr.open_zarr(restored, consolidated=False)["temp"].values
    assert values.tolist() == np.arange(12.0).reshape(4, 3).tolist()


@pytest.mark.contract
def test_since_with_tensogram_is_refused_and_writes_nothing(tmp_path: Path) -> None:
    store = _adopted_store(tmp_path)
    since = _snapshot_of(_create(store, tmp_path / "full.zip"))
    before = _tree(tmp_path)

    result = _create(store, tmp_path / "inc.tgm", "--since", since, "--archive-format", "tensogram")

    assert result.exit_code == 2 and "incremental" in result.output
    assert _tree(tmp_path) == before


@pytest.mark.contract
def test_zip_with_a_tgm_path_is_a_usage_error_and_writes_nothing(tmp_path: Path) -> None:
    store = _adopted_store(tmp_path)
    before = _tree(tmp_path)

    result = _create(store, tmp_path / "a.tgm")

    assert result.exit_code == 2 and ".tgm" in result.output
    assert _tree(tmp_path) == before


@pytest.mark.contract
@pytest.mark.parametrize(
    "flags",
    [[], ["--inventory"]],
    ids=["snapshot_without_inventory", "inventory_without_a_recorded_archive"],
)
def test_since_a_snapshot_no_archive_recorded_refuses_naming_a_full_create_and_writes_nothing(
    tmp_path: Path, flags: list[str]
) -> None:
    store = _adopted_store(tmp_path)
    assert _create(store, tmp_path / "full.zip").exit_code == 0
    take = ["snapshot", "take", "--target", store.as_uri(), "-f", "json", *flags]
    taken = json.loads(CliRunner().invoke(cli, take).stdout)
    assert (taken["inventory"] is None) == (flags == [])
    before = _tree(tmp_path)

    result = _create(store, tmp_path / "inc.zip", "--since", taken["snapshot_id"])

    assert result.exit_code == 1, result.output
    assert "firecube archive create" in result.output
    assert not (tmp_path / "inc.zip").exists()
    assert _tree(tmp_path) == before


@pytest.mark.contract
def test_incremental_create_refuses_an_existing_output_even_with_overwrite(tmp_path: Path) -> None:
    store = _adopted_store(tmp_path)
    full = tmp_path / "full.zip"
    since = _snapshot_of(_create(store, full))
    ancestor, before = full.read_bytes(), _tree(tmp_path)

    result = _create(store, full, "--since", since, "--overwrite", "--yes-i-really-mean-it")

    assert result.exit_code == 1, result.output
    assert "--overwrite" in result.output
    assert full.read_bytes() == ancestor
    assert _tree(tmp_path) == before


@pytest.mark.contract
def test_create_records_snapshot_inventory_uri_digest_and_predecessor_in_its_run(
    tmp_path: Path, subtests
) -> None:
    store = _adopted_store(tmp_path)
    full, inc = tmp_path / "full.zip", tmp_path / "inc.zip"
    first = _create(store, full)
    (store / "temp/c/0/0").write_bytes(b"re-ingested")
    second = _create(store, inc, "--since", _snapshot_of(first))
    completed: dict[str, list[tuple[str, dict]]] = {}
    for log in (store / ".firecube/runs").glob("archive-create-*/events-*.jsonl"):
        for event in map(json.loads, log.read_text().splitlines()):
            if event["event_type"] == "maintenance_completed":
                uri = event["meta"]["target_archive"]
                completed.setdefault(uri, []).append((log.parent.name, event["meta"]))
    assert {uri: len(runs) for uri, runs in completed.items()} == {
        full.as_uri(): 1,
        inc.as_uri(): 1,
    }
    metas = {meta["mode"]: meta for [(_, meta)] in completed.values()}
    assert set(metas) == {"full", "incremental"}

    for mode, archive, result, predecessor in [
        ("full", full, first, None),
        ("incremental", inc, second, full.as_uri()),
    ]:
        with subtests.test(msg=mode):
            meta = metas[mode]
            inventory = store / ".firecube/releases/inventories" / f"{meta['inventory']}.json"
            assert meta["snapshot"] == _snapshot_of(result)
            assert inventory.is_file()
            assert meta["target_archive"] == archive.as_uri()
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            assert meta["archive_digest"] == f"sha256:{digest}"
            assert meta["predecessor"] == predecessor
    assert metas["full"]["inventory"] != metas["incremental"]["inventory"]


@pytest.mark.contract
def test_python_create_accepts_an_uppercase_zip_format_and_writes_a_zip(tmp_path: Path) -> None:
    store = _adopted_store(tmp_path)
    archive = tmp_path / "upper.zip"

    with firecube.open_product(store.as_uri(), format="zarr") as product:
        product.archive.create(archive.as_uri(), format="ZIP")

    assert zipfile.is_zipfile(archive)


@pytest.mark.contract
def test_python_restore_accepts_an_uppercase_zip_format_and_restores_the_store(
    tmp_path: Path,
) -> None:
    store = _adopted_store(tmp_path)
    archive = tmp_path / "a.zip"
    assert _create(store, archive).exit_code == 0
    restored = tmp_path / "r.zarr"

    firecube.restore_archive(archive.as_uri(), restored.as_uri(), format="ZIP")

    values = xr.open_zarr(restored, consolidated=False)["temp"].values
    assert values.tolist() == np.arange(12.0).reshape(4, 3).tolist()
