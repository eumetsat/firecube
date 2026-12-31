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

"""W3.4: Archive restore opens a synthetic WAL run + audit trail.

These tests assert that ``firecube archive restore`` records a first-class
``archive_restore`` run in the target's ``.firecube/`` control plane so the
audit trail (``firecube chunks runs list``) shows when and how the product
was restored, and whether the restore succeeded or failed.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import zipfile
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner

import firecube
from firecube.cli.main import cli
from firecube.core.archive.tensogram.converter import zarr_to_tgm
from firecube.core.archive.zip import archive as zip_archive
from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.controlplane._upgrade import LegacyUpgrade
from firecube.core.controlplane.types import MAINTENANCE_OP_SCRUB, WriteDomain
from firecube.core.errors import (
    ConfigurationError,
    ExclusiveMaintenanceRefusedError,
    FirecubeError,
    ProductLabelMismatchError,
    ProductUnderMaintenanceError,
)
from firecube.core.product.open import open_product
from firecube.core.storage.uri import StorageUri
from firecube.maintenance._run import MaintenanceRun
from firecube.maintenance.archive import (
    ArchiveClaimError,
    ArchiveConversionError,
    create_archive,
    restore_archive,
)
from firecube.maintenance.zarr.metadata import adopt_product
from tests.helpers.ledger import FIXTURES, attempt_markers, ledger_entries, schema_doc
from tests.helpers.storage import make_test_binding, make_test_session

pytestmark = pytest.mark.integration


def _local_env(tmp_path: Path) -> dict[str, str]:
    return {"FIRECUBE_STORAGE_TYPE": "local", "FIRECUBE_TARGET_PATH": str(tmp_path)}


def _make_dataset() -> xr.Dataset:
    rng = np.random.default_rng(7)
    return xr.Dataset(
        {
            "FWI": (
                ["timestamp", "lat", "lon"],
                rng.random((4, 3, 5)).astype("float32"),
                {"units": "1"},
            ),
        },
        coords={
            "timestamp": np.arange(4),
            "lat": np.linspace(-10.0, 10.0, 3, dtype="float32"),
            "lon": np.linspace(0.0, 20.0, 5, dtype="float32"),
        },
        attrs={"Conventions": "CF-1.8"},
    )


def _read_run_events(target: Path, run_id: str) -> list[dict]:
    run_dir = target / ".firecube" / "runs" / run_id
    events: list[dict] = []
    for path in sorted(run_dir.glob("events-*.jsonl")):
        events.extend(
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        )
    return events


def _read_run_meta(target: Path, run_id: str) -> dict:
    run_meta_path = target / ".firecube" / "runs" / run_id / "run.json"
    return json.loads(run_meta_path.read_text(encoding="utf-8"))


def _assert_archive_restore_lifecycle_meta(
    events: list[dict],
    *,
    source_archive: str,
    target_product: str | None = None,
) -> None:
    lifecycle = [
        event
        for event in events
        if event["event_type"] in {"run_started", "run_completed", "run_failed"}
    ]
    assert lifecycle, "expected archive_restore lifecycle events"
    for event in lifecycle:
        meta = event["meta"]
        assert meta["run_kind"] == "archive_restore"
        assert meta["source_archive"] == source_archive
        if target_product is not None:
            assert meta["target_product"] == target_product


def _list_archive_restore_runs(workspace: Path, output_base: Path, product: str):
    manager = ChunkManager(binding=make_test_binding(output_base), workspace=workspace)
    try:
        return [
            run for run in manager.list_runs(product=product) if "archive-restore-" in run.run_id
        ]
    finally:
        manager.close()


def test_successful_restore_records_archive_restore_run(tmp_path: Path) -> None:
    runner = CliRunner()
    env = _local_env(tmp_path)
    source_zarr = tmp_path / "source.zarr"
    archive_path = tmp_path / "archive.tgm"
    restored = tmp_path / "restored.zarr"
    workspace = tmp_path / "workspace"
    workspace.mkdir()

    _make_dataset().to_zarr(source_zarr, group="F024")
    zarr_to_tgm(str(source_zarr), str(archive_path), group="F024")

    archive_uri = StorageUri.from_local_path(archive_path).to_str()
    target_uri = StorageUri.from_local_path(restored).to_str()
    result = runner.invoke(
        cli,
        [
            "archive",
            "restore",
            "--archive",
            archive_uri,
            "--target",
            target_uri,
            "--product-name",
            "restored.zarr",
            "--storage-type",
            "local",
            "--storage-driver",
            "fsspec",
        ],
        env=env,
    )
    assert result.exit_code == 0, result.output

    archive_runs = _list_archive_restore_runs(workspace, tmp_path, "restored.zarr")
    assert len(archive_runs) == 1
    run = archive_runs[0]
    assert run.status == "complete"

    events = _read_run_events(restored, run.run_id)
    assert events, "expected WAL events for archive_restore run"
    started_events = [e for e in events if e["event_type"] == "run_started"]
    completed_events = [e for e in events if e["event_type"] == "run_completed"]
    assert started_events, "expected run_started event"
    assert completed_events, "expected run_completed event"

    started_meta = started_events[0]["meta"]
    assert started_meta["run_kind"] == "archive_restore"
    assert started_meta["source_archive"] == archive_uri
    assert started_meta["target_product"] == target_uri
    _assert_archive_restore_lifecycle_meta(
        events,
        source_archive=archive_uri,
        target_product=target_uri,
    )

    run_meta = _read_run_meta(restored, run.run_id)
    assert run_meta["status"] == "complete"
    assert run_meta["product"] == "restored.zarr"


def test_successful_restore_appears_in_chunks_runs_list_cli(tmp_path: Path) -> None:
    runner = CliRunner()
    env = _local_env(tmp_path)
    source_zarr = tmp_path / "source.zarr"
    archive_path = tmp_path / "archive.tgm"
    restored = tmp_path / "restored.zarr"

    _make_dataset().to_zarr(source_zarr, group="F024")
    zarr_to_tgm(str(source_zarr), str(archive_path), group="F024")

    restore_result = runner.invoke(
        cli,
        [
            "archive",
            "restore",
            "--archive",
            StorageUri.from_local_path(archive_path).to_str(),
            "--target",
            StorageUri.from_local_path(restored).to_str(),
            "--product-name",
            "restored.zarr",
            "--storage-type",
            "local",
            "--storage-driver",
            "fsspec",
        ],
        env=env,
    )
    assert restore_result.exit_code == 0, restore_result.output

    list_result = runner.invoke(
        cli,
        [
            "chunks",
            "runs",
            "list",
            "--target",
            StorageUri.from_local_path(restored).to_str(),
            "--format",
            "json",
        ],
        env=env,
    )
    assert list_result.exit_code == 0, list_result.output
    runs_output = list_result.output.split("\n--- Logging error ---", 1)[0]
    runs = json.loads(runs_output)
    archive_runs = [r for r in runs if "archive-restore-" in r["run_id"]]
    assert len(archive_runs) == 1
    assert archive_runs[0]["status"] == "complete"


def test_failed_restore_records_status_failed(tmp_path: Path, monkeypatch) -> None:
    runner = CliRunner()
    env = _local_env(tmp_path)
    source_zarr = tmp_path / "source.zarr"
    archive_path = tmp_path / "archive.tgm"
    restored = tmp_path / "restored.zarr"
    workspace = tmp_path / "workspace"
    workspace.mkdir()

    _make_dataset().to_zarr(source_zarr, group="F024")
    zarr_to_tgm(str(source_zarr), str(archive_path), group="F024")

    archive_uri = StorageUri.from_local_path(archive_path).to_str()
    target_uri = StorageUri.from_local_path(restored).to_str()

    def failing_tgm_to_zarr(*args, **kwargs):
        raise ValueError("injected restore failure")

    # The restore is admitted by the preflight and the claim; the converter then fails.
    monkeypatch.setattr("firecube.core.archive.tensogram.restore.tgm_to_zarr", failing_tgm_to_zarr)
    failed_restore = runner.invoke(
        cli,
        [
            "archive",
            "restore",
            "--archive",
            archive_uri,
            "--target",
            target_uri,
            "--product-name",
            "restored.zarr",
            "--storage-type",
            "local",
            "--storage-driver",
            "fsspec",
        ],
        env=env,
    )
    assert failed_restore.exit_code != 0
    assert "injected restore failure" in failed_restore.output

    archive_runs = _list_archive_restore_runs(workspace, tmp_path, "restored.zarr")
    # A restore that fails has no ledger outcome, so no listing shows it; its run.json keeps it.
    assert archive_runs == []
    records = sorted((restored / ".firecube" / "runs").glob("archive-restore-*/run.json"))
    failed_ids = [p.parent.name for p in records if json.loads(p.read_text())["status"] == "failed"]
    assert len(failed_ids) == 1, (
        f"expected exactly one failed archive_restore run.json; got {[p.parent.name for p in records]}"
    )

    failed_meta = _read_run_meta(restored, failed_ids[0])
    assert failed_meta["status"] == "failed"
    assert failed_meta.get("error")

    events = _read_run_events(restored, failed_ids[0])
    failed_events = [e for e in events if e["event_type"] == "run_failed"]
    assert failed_events, "expected run_failed event"
    failed_event_meta = failed_events[0]["meta"]
    assert failed_event_meta["run_kind"] == "archive_restore"
    assert failed_event_meta["source_archive"] == archive_uri
    _assert_archive_restore_lifecycle_meta(
        events,
        source_archive=archive_uri,
        target_product=target_uri,
    )


def test_restore_onto_an_existing_target_is_refused_before_any_run(labelled_zip: Path) -> None:
    target = labelled_zip / "r.zarr"
    args = ["archive", "restore", "--archive", (labelled_zip / "made.zip").as_uri()]
    args += ["--target", target.as_uri()]

    first = CliRunner().invoke(cli, args)
    second = CliRunner().invoke(cli, args)

    assert first.exit_code == 0, first.output
    assert second.exit_code != 0
    assert "already exists" in second.output.lower()
    runs = sorted((target / ".firecube" / "runs").glob("archive-restore-*/run.json"))
    assert [json.loads(p.read_text())["status"] for p in runs] == ["complete"]


@pytest.fixture
def labelled_zip(tmp_path: Path) -> Path:
    """A product store `s.zarr` labelled LBL, its zip archive `made.zip` and a bad `bad.zip`."""
    with zipfile.ZipFile(tmp_path / "bad.zip", "w") as bad:
        bad.writestr("stray.txt", "no root zarr.json")
    store = tmp_path / "s.zarr"
    zarr.open_group(str(store), mode="w").create_array("a", shape=(3,), dtype="f8")
    with _open(store) as product:
        adopt_product(product)
        create_archive(product, **_zip_args(tmp_path / "made.zip"))
    return tmp_path


def _open(path: Path, label: str = "LBL"):
    uri = StorageUri.from_local_path(path)
    return open_product(uri, format="zarr", product_name=label, require_label=False)


def _zip_args(archive: Path) -> dict:
    return {"archive": archive.as_uri(), "archive_path": str(archive), "archive_format": "zip"}


def _hold_write_claim(product) -> None:
    # A region claim is taken only by a run that holds an attempt marker; the marker refuses.
    product.manager.record_run_started(
        product="LBL", run_id="probe-holder", output_path="", output_format="zarr", size=0, meta={}
    )
    domain = WriteDomain(product="LBL", category="zarr_region", name="probe")
    product.manager.acquire_claim(product="LBL", domain=domain, owner_id="probe-holder")


@pytest.mark.parametrize(
    ("target", "label", "archive", "held", "error"),
    [
        ("r.zarr", "OTHER", "made.zip", False, ProductLabelMismatchError),
        ("r.zarr", "LBL", "gone.zip", False, FileNotFoundError),
        ("s.zarr", "LBL", "made.zip", False, ArchiveConversionError),
        ("r.zarr", "LBL", "made.zip", True, ArchiveClaimError),
        ("r.zarr", "LBL", "bad.zip", False, ArchiveConversionError),
    ],
    ids=[
        "label_differs_from_archive",
        "archive_missing",
        "target_exists_without_overwrite",
        "write_claim_held",
        "archive_without_root_metadata",
    ],
)
def test_restore_dry_run_raises_each_preflight_refusal(
    labelled_zip, target, label, archive, held, error
):
    with _open(labelled_zip / target, label) as product, pytest.raises(error):
        if held:
            _hold_write_claim(product)
        restore_archive(product, **_zip_args(labelled_zip / archive), dry_run=True)


@pytest.mark.parametrize(
    ("store", "options", "archive", "held", "error"),
    [
        ("s.zarr", {"group": "F024"}, "new.zip", False, ConfigurationError),
        ("s.zarr", {}, "made.zip", False, ArchiveConversionError),
        ("s.zarr", {}, "new.zip", True, ArchiveClaimError),
        ("none.zarr", {}, "new.zip", False, ArchiveConversionError),
    ],
    ids=[
        "zip_only_option",
        "archive_exists_without_overwrite",
        "write_claim_held",
        "source_missing",
    ],
)
def test_create_dry_run_raises_each_preflight_refusal(
    labelled_zip, store, options, archive, held, error
):
    with _open(labelled_zip / store) as product, pytest.raises(error):
        if held:
            _hold_write_claim(product)
        create_archive(product, **_zip_args(labelled_zip / archive), **options, dry_run=True)


@pytest.mark.parametrize("op", ["create", "restore"])
def test_clean_dry_run_takes_no_claim_and_records_no_run(labelled_zip, op, monkeypatch):
    store = labelled_zip / "s.zarr"
    target = labelled_zip / "r.zarr"
    acquired: list[str] = []
    real_acquire = ChunkManager.acquire_claim

    def spy(self, **kwargs):
        acquired.append(kwargs["product"])
        return real_acquire(self, **kwargs)

    with _open(store if op == "create" else target) as product:
        monkeypatch.setattr(ChunkManager, "acquire_claim", spy)
        before = [r.run_id for r in product.manager.list_runs(product="LBL")]
        if op == "create":
            create_archive(product, **_zip_args(labelled_zip / "new.zip"), dry_run=True)
        else:
            restore_archive(product, **_zip_args(labelled_zip / "made.zip"), dry_run=True)

        assert acquired == []
        assert product.manager.held_claims(product="LBL") == ()
        assert [r.run_id for r in product.manager.list_runs(product="LBL")] == before
    assert not (labelled_zip / "new.zip").exists() and not (target / "zarr.json").exists()


@pytest.mark.parametrize("dry_run", [False, True], ids=["real", "dry"])
@pytest.mark.parametrize("blocker", ["writer", "maintenance", "started_run"])
def test_refused_restore_writes_nothing_into_the_target(labelled_zip, dry_run, blocker):
    target = labelled_zip / "r.zarr"

    def held() -> dict[str, bytes | None]:  # every path of the target, None for a directory
        return {
            p.relative_to(target).as_posix(): p.read_bytes() if p.is_file() else None
            for p in sorted(target.rglob("*"))
        }

    with _open(target) as product, ExitStack() as stack:
        if blocker == "writer":
            _hold_write_claim(product)
        elif blocker == "maintenance":
            other = MaintenanceRun(
                product.manager, product="LBL", op=MAINTENANCE_OP_SCRUB, run_id="other-maint"
            )
            other.admit()
            stack.enter_context(other.claimed())
        else:
            product.manager.record_run_started(
                product="LBL", run_id="dead-run", output_path="", output_format="zarr", size=0,
                meta={},
            )  # fmt: skip
        before = held()
        with pytest.raises((ArchiveClaimError, ExclusiveMaintenanceRefusedError)):
            restore_archive(product, **_zip_args(labelled_zip / "made.zip"), dry_run=dry_run)
        after = held()
        assert after.keys() == before.keys(), "a refused restore added or removed a path"
        # Only an original claim record may change its content: the heartbeat rewrites it.
        rewritten = {p for p in before if after[p] != before[p] and "claims" not in p.split("/")}
        assert not rewritten, f"a refused restore rewrote {sorted(rewritten)}"
    assert not list((target / ".firecube" / "runs").glob("archive-restore-*"))


def test_create_dry_run_refuses_after_label_drift(labelled_zip):
    store = labelled_zip / "s.zarr"
    with _open(store) as product:
        before = [r.run_id for r in product.manager.list_runs(product="LBL")]
        (store / ".firecube" / "product.json").write_text('{"product": "OTHER"}')
        with pytest.raises(ProductLabelMismatchError):
            create_archive(product, **_zip_args(labelled_zip / "new.zip"), dry_run=True)
        assert product.manager.held_claims(product="LBL") == ()
        assert [r.run_id for r in product.manager.list_runs(product="LBL")] == before
    assert not (labelled_zip / "new.zip").exists()


@pytest.mark.parametrize("base", ["release", "snapshot"])
def test_incremental_chain_restores_the_product_object_for_object(tmp_path: Path, base: str):
    store = tmp_path / "p.zarr"
    data = {"temp": (("time", "x"), np.arange(12.0).reshape(4, 3))}
    xr.Dataset(data).to_zarr(store, zarr_format=3, encoding={"temp": {"chunks": (1, 3)}})
    target, runner = ["--target", store.as_uri()], CliRunner()
    full, inc, restored = tmp_path / "full.zip", tmp_path / "inc.zip", tmp_path / "r.zarr"
    adopt = ["adopt", *target, "--product-name", "p.zarr", "--yes-i-really-mean-it"]
    assert runner.invoke(cli, adopt).exit_code == 0
    if base == "release":
        release = ["release", "create", "1.0", *target, "--output", full.as_uri()]
        assert runner.invoke(cli, [*release, "--yes-i-really-mean-it"]).exit_code == 0
        since = "1.0"
    else:
        created = runner.invoke(cli, ["archive", "create", *target, "--archive", full.as_uri()])
        since = created.output.split("Snapshot: ")[1].split()[0]
    (store / "temp/c/0/0").write_bytes(b"re-ingested chunk")
    (store / "temp/c/9").mkdir()
    (store / "temp/c/9/0").write_bytes(b"new chunk")
    (store / "temp/c/3/0").unlink()

    def objects(root: Path) -> dict[str, bytes]:
        found = [p for p in sorted(root.rglob("*")) if p.is_file()]
        return {
            p.relative_to(root).as_posix(): p.read_bytes()
            for p in found
            if ".firecube" not in p.relative_to(root).parts
        }

    create = ["archive", "create", *target, "--archive", inc.as_uri(), "--since", since]
    made = runner.invoke(cli, create)
    restore = ["archive", "restore", "--archive", inc.as_uri(), "--target", restored.as_uri()]
    back = runner.invoke(cli, restore)

    assert made.exit_code == 0 and back.exit_code == 0, (made.output, back.output)
    with zipfile.ZipFile(inc) as payload:
        entries = set(payload.namelist())
    assert {"temp/c/0/0", "temp/c/9/0"} <= entries and "temp/c/1/0" not in entries
    assert objects(restored) == objects(store)
    assert "temp/c/3/0" not in objects(restored) and "temp/c/9/0" in objects(restored)


def test_restore_refuses_a_label_stamped_between_the_preflight_and_the_claim(
    labelled_zip, monkeypatch
):
    target = labelled_zip / "r.zarr"
    real_acquire = ChunkManager.acquire_claim

    def acquire_after_drift(self, **kwargs):
        granted = real_acquire(self, **kwargs)
        (target / ".firecube" / "product.json").write_text('{"product": "OTHER"}')
        return granted

    monkeypatch.setattr(ChunkManager, "acquire_claim", acquire_after_drift)
    warnings: list[str] = []
    with _open(target) as product, pytest.raises(ProductLabelMismatchError):
        restore_archive(product, **_zip_args(labelled_zip / "made.zip"), warn=warnings.append)
    # Refused under the claim, before the run: no failure record is attempted, so no warning.
    assert warnings == []
    assert not (target / "zarr.json").exists()
    assert not list((target / ".firecube" / "runs").glob("archive-restore-*"))


def _restore_chain_holding_active_keys(tmp_path: Path, *, delta_deletes: str | None) -> Path:
    """Restore a two-archive chain whose archives hold active-run keys; return the target.

    The CLI makes a full and a delta archive of a plain store. The test then adds the keys the
    way an archive of a live product holds them: attempt markers for runs `run-a` and `run-b`
    in the full archive; a marker for `run-c` in the delta, which also lists the marker of
    `delta_deletes` as deleted.
    """
    store, full, inc, restored = (tmp_path / n for n in ("p.zarr", "f.zip", "i.zip", "r.zarr"))
    xr.Dataset({"t": (("x",), np.arange(4.0))}).to_zarr(store, zarr_format=3)
    target, runner = ["--target", store.as_uri()], CliRunner()
    adopt = ["adopt", *target, "--product-name", "p.zarr", "--yes-i-really-mean-it"]
    assert runner.invoke(cli, adopt).exit_code == 0
    created = runner.invoke(cli, ["archive", "create", *target, "--archive", full.as_uri()])
    since = created.output.split("Snapshot: ")[1].split()[0]
    (store / "t/c/0").write_bytes(b"re-ingested chunk")
    create = ["archive", "create", *target, "--archive", inc.as_uri(), "--since", since]
    assert runner.invoke(cli, create).exit_code == 0

    def rewrite(path: Path, add: dict[str, bytes], marker_edit: dict | None = None) -> None:
        with zipfile.ZipFile(path) as zf:
            members = {name: zf.read(name) for name in zf.namelist()}
        members.update(add)
        if marker_edit is not None:
            marker = {**json.loads(members["firecube-archive.json"]), **marker_edit}
            members["firecube-archive.json"] = json.dumps(marker).encode()
        with zipfile.ZipFile(path, "w") as out:
            for name, data in members.items():
                out.writestr(name, data)

    rewrite(
        full, {".firecube/attempts/run-a~1.json": b"{}", ".firecube/attempts/run-b~1.json": b"{}"}
    )
    digest = "sha256:" + hashlib.sha256(full.read_bytes()).hexdigest()
    deleted = [f".firecube/attempts/{delta_deletes}~1.json"] if delta_deletes else []
    newer = {".firecube/attempts/run-c~1.json": b"{}"}
    rewrite(inc, newer, {"deleted_keys": deleted, "previous_backup_digest": digest})
    restore = ["archive", "restore", "--archive", inc.as_uri(), "--target", restored.as_uri()]
    back = runner.invoke(cli, restore)
    assert back.exit_code == 0, back.output
    return restored


def test_chain_restore_copies_no_attempt_marker(tmp_path: Path):
    restored = _restore_chain_holding_active_keys(tmp_path, delta_deletes=None)

    assert attempt_markers(restored) == []


def test_chain_restore_keeps_no_marker_after_a_delta_deletes_one(
    tmp_path: Path,
):
    restored = _restore_chain_holding_active_keys(tmp_path, delta_deletes="run-a")

    assert attempt_markers(restored) == []


_SCHEMA_KEY = ".firecube/schema.json"
_SCHEMA_V2 = b'{"schema_version": "v2", "layout": "chunkmanager-v2", "created_at": 1.0}'
_SCHEMA_V3 = b'{"schema_version": "v3", "layout": "ledger-v1", "created_at": 1.0}'


def _rewrite_zip(archive: Path, *, drop: tuple[str, ...] = (), add: dict[str, bytes]) -> None:
    with zipfile.ZipFile(archive) as zf:
        members = {n: zf.read(n) for n in zf.namelist() if not n.startswith(drop)}
    with zipfile.ZipFile(archive, "w") as out:
        for name, data in (members | add).items():
            out.writestr(name, data)


def _marked_runs(store: Path) -> set[str]:
    return {marker["run_id"] for marker in attempt_markers(store)}


def _adopted_target(path: Path) -> list[str]:
    """Make a store labelled LBL that holds one adopt run; return its run ids."""
    zarr.open_group(str(path), mode="w").create_array("a", shape=(3,), dtype="f8")
    with _open(path) as product:
        adopt_product(product)
        return [run.run_id for run in product.manager.list_runs(product="LBL")]


def _preledger_zip(labelled_zip: Path) -> tuple[Path, set[str]]:
    """Make `made.zip` a zip taken before the ledger; return it and the run ids it archives.

    The archived history is the frozen v0.1.8 fixture, so its `run.json` files carry no `attempt`
    field and an upgrade must number each of them.
    """
    archive = labelled_zip / "made.zip"
    old_runs = FIXTURES / "v018-minimal" / ".firecube" / "runs"
    history = {
        f".firecube/runs/{p.parent.name}/{p.name}": p.read_bytes().replace(b"store.zarr", b"LBL")
        for p in old_runs.rglob("*")
        if p.is_file()
    }
    assert b'"attempt"' not in b"".join(history.values()), "the fixture holds a new-layout run"
    _rewrite_zip(
        archive,
        drop=(
            ".firecube/ledger/",
            ".firecube/checkpoint/",
            ".firecube/attempts/",
            ".firecube/runs/",
        ),
        add={_SCHEMA_KEY: _SCHEMA_V2, **history},
    )
    return archive, {p.name for p in old_runs.iterdir()}


def test_restore_preledger_upgrades_the_archive_and_numbers_the_restore_once(
    labelled_zip: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A zip taken before the ledger is upgraded by its own restore, into a target that held a ledger.

    The started run gets an attempt marker.
    """
    archive, archived = _preledger_zip(labelled_zip)
    target = labelled_zip / "r.zarr"
    targets_own = _adopted_target(target)
    hooked: list[str] = []
    outcome: list[str] = []
    real_clear = zip_archive.clear_target

    def clear_then_start_an_ingest(*args: Any, **kwargs: Any) -> Any:
        cleared = real_clear(*args, **kwargs)
        hooked.append("cleared")
        with _open(target) as other:
            record = {"product": "LBL", "run_id": "refused-ingest", "output_path": "", "size": 0}
            try:
                other.manager.record_run_started(**record, output_format="zarr", meta={})
                outcome.append("admitted")
            except ProductUnderMaintenanceError:
                outcome.append("refused")
        return cleared

    monkeypatch.setattr(zip_archive, "clear_target", clear_then_start_an_ingest)
    with _open(target) as product:
        restore_archive(product, **_zip_args(archive), overwrite=True)
        visible = {run.run_id for run in product.manager.list_runs(product="LBL")}

    assert hooked == ["cleared"] and outcome == ["refused"], (hooked, outcome)
    assert (schema_doc(target)["schema_version"], schema_doc(target)["layout"]) == (
        "v3",
        "ledger-v1",
    )
    numbered = [entry["run_id"] for entry in ledger_entries(target)]
    assert archived <= visible
    assert sorted(i for i in numbered if i in archived) == sorted(archived - {"run-started"})
    assert "run-started" in _marked_runs(target)
    assert len([i for i in numbered if i.startswith("archive-restore-")]) == 1
    assert not set(numbered) & ({"refused-ingest"} | set(targets_own))


def test_restore_ledger_carries_ledger_and_checkpoint_as_bytes(
    labelled_zip: Path,
) -> None:
    """A zip of a ledger store restored into a v2 target is that ledger, and nothing is numbered twice."""
    archive, target = labelled_zip / "made.zip", labelled_zip / "r.zarr"
    _rewrite_zip(archive, add={_SCHEMA_KEY: _SCHEMA_V3})
    with zipfile.ZipFile(archive) as zf:
        carried = {n: zf.read(n) for n in zf.namelist() if n.startswith((".firecube/ledger/", ".firecube/checkpoint/"))}  # fmt: skip
    _adopted_target(target)
    for directory in ("ledger", "checkpoint", "attempts"):
        shutil.rmtree(target / ".firecube" / directory, ignore_errors=True)
    (target / _SCHEMA_KEY).write_bytes(_SCHEMA_V2)
    with _open(target) as product:
        restore_archive(product, **_zip_args(archive), overwrite=True)

    assert schema_doc(target)["layout"] == "ledger-v1"
    assert carried, "the zip of a ledger store holds no ledger/"
    assert {name: (target / name).read_bytes() for name in carried} == carried
    numbered = len(ledger_entries(target))
    record = {"product": "LBL", "run_id": "next", "output_path": "", "size": 0}
    with _open(target) as product:
        product.manager.record_run_started(**record, output_format="zarr", meta={})
        product.manager.record_run_terminal(
            **record, output_format="zarr", meta={}, status="complete"
        )
    assert len(ledger_entries(target)) == numbered + 1


def test_restore_into_a_control_plane_only_target_replaces_the_ledger_it_held(
    labelled_zip: Path,
) -> None:
    """A target that is only `.firecube/` and holds another ledger ends with the archive's ledger."""
    archive, target = labelled_zip / "made.zip", labelled_zip / "r.zarr"
    held = _adopted_target(target)
    with _open(target) as product:  # more entries than the archive holds, so a leftover shows
        for i in range(3):
            record = {"product": "LBL", "run_id": f"held-{i}", "output_path": "", "size": 0}
            product.manager.record_run_started(**record, output_format="zarr", meta={})
            product.manager.record_run_terminal(**record, output_format="zarr", meta={}, status="complete")  # fmt: skip
            held.append(f"held-{i}")
    for node in target.iterdir():
        if node.name != ".firecube":
            shutil.rmtree(node) if node.is_dir() else node.unlink()
    with zipfile.ZipFile(archive) as zf:
        carried = {n: zf.read(n) for n in zf.namelist() if n.startswith(".firecube/ledger/")}
    with _open(target) as product:
        restore_archive(product, **_zip_args(archive))

    restored = {p.relative_to(target).as_posix(): p.read_bytes() for p in (target / ".firecube/ledger").rglob("*.json")}  # fmt: skip
    assert carried and carried.items() <= restored.items()
    own = [e["run_id"] for e in ledger_entries(target) if e["run_id"].startswith("archive-restore-")]  # fmt: skip
    assert len(restored) == len(carried) + len(own) == len(carried) + 1
    assert not {e["run_id"] for e in ledger_entries(target)} & set(held)


def _record_run(product: Any, run_id: str, slots: list[list[int]] | None = None) -> None:
    """Record a complete run of the plugin `probe`, with one span of group `g` over `slots`."""
    record = {"product": "LBL", "run_id": run_id, "output_path": "", "size": 0}
    meta = {"plugin": "probe"}
    product.manager.record_run_started(**record, output_format="zarr", meta=meta)
    if slots:
        coverage = SpanCoverage(group="g", arrays=["a"], time_index_ranges=slots)
        product.manager.record_span(
            product="LBL", run_id=run_id, batch_id="b", group="g", status="active",
            coverage=coverage, meta={"plugin": "probe", "group": "g"},
        )  # fmt: skip
    product.manager.record_run_terminal(**record, output_format="zarr", meta=meta, status="complete")  # fmt: skip


def _add_run(path: Path, run_id: str, slots: list[list[int]] | None = None) -> None:
    with _open(path) as product:
        _record_run(product, run_id, slots)


def _state(path: Path) -> tuple[Any, ...]:
    """What a reader sees: layout, runs, coverage, spans and the ledger without restore runs."""
    with _open(path) as product:
        manager = product.manager
        runs = {r.run_id: r.status for r in manager.list_runs(product="LBL")}
        coverage = {g: [list(r) for r in v] for g, v in manager.slot_coverage(product="LBL").items()}  # fmt: skip
        spans = sorted(s.key for s in manager.list_spans(product="LBL"))
    kept = {i: s for i, s in runs.items() if not i.startswith("archive-restore-")}
    kinds = sorted((e["kind"], e["run_id"]) for e in ledger_entries(path) if not e["run_id"].startswith("archive-restore-"))  # fmt: skip
    return schema_doc(path)["layout"], kept, coverage, spans, kinds


def _age_dead_attempts(path: Path) -> None:
    """Make every attempt marker and held claim of `path` stale, and sweep the dead runs."""
    for marker in (path / ".firecube/attempts").glob("*.json"):
        marker.write_text(json.dumps({**json.loads(marker.read_text()), "hb": time.time() - 10000}))
    for claim in (path / ".firecube/claims").glob("*.json"):
        doc = json.loads(claim.read_text())
        if doc.get("state") == "held":
            claim.write_text(json.dumps({**doc, "last_heartbeat_at": time.time() - 10000}))
    with _open(path) as product:
        product.manager.abandon_stale_runs(product="LBL", reason="dead restore", dry_run=False)


_UPGRADE_CUTS = [
    pytest.param("_number", 1, id="before_the_first_number"),
    pytest.param("_entry_document", 2, id="mid_numbering"),
    pytest.param("_mark_open_runs", 1, id="markers"),
    pytest.param("_fence", 1, id="fence"),
    pytest.param("_checkpoint", 1, id="checkpoint"),
    pytest.param("_remove_old_directory", 1, id="old_directory_removal"),
    pytest.param("_swap", 1, id="swap"),
]


@pytest.mark.parametrize(("step", "nth"), _UPGRADE_CUTS)
def test_failed_upgrade_inside_a_restore_leaves_the_old_layout_and_the_next_writer_resumes(
    labelled_zip: Path, monkeypatch: pytest.MonkeyPatch, step: str, nth: int
) -> None:
    """A cut upgrade is never stamped v3: the next writer finishes it, as after a clean restore.

    The restore is recorded failed with no ledger number, so the upgrade meets no foreign
    terminal entry. A second restore is refused by the archived started run's marker, as it
    is on a clean store, and after the stale sweep both stores restore alike.
    """
    archive, _ = _preledger_zip(labelled_zip)
    clean, target = labelled_zip / "clean.zarr", labelled_zip / "r.zarr"
    for path in (clean, target):
        _adopted_target(path)
    with _open(clean) as product:
        restore_archive(product, **_zip_args(archive), overwrite=True)
    _add_run(clean, "next", [[20, 21]])
    expected = _state(clean)
    assert expected[2], "the archived history covers no slot"

    real, calls = getattr(LegacyUpgrade, step), []

    def cut_once(self: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(step)
        if len(calls) == nth:
            raise OSError("upgrade cut")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(LegacyUpgrade, step, cut_once)
    with _open(target) as product, pytest.raises((OSError, FirecubeError)):
        restore_archive(product, **_zip_args(archive), overwrite=True)

    assert len(calls) >= nth, "the restore never reached the cut"
    assert schema_doc(target)["layout"] == "chunkmanager-v2"
    own = [json.loads(p.read_text())["status"] for p in (target / ".firecube/runs").glob("archive-restore-*/run.json")]  # fmt: skip
    assert own == ["failed"]
    assert not [e for e in ledger_entries(target) if e["run_id"].startswith("archive-restore-")]
    _add_run(target, "next", [[20, 21]])
    assert _state(target) == expected
    for path in (clean, target):
        with _open(path) as product, pytest.raises((ArchiveClaimError, ExclusiveMaintenanceRefusedError)):  # fmt: skip
            restore_archive(product, **_zip_args(archive), overwrite=True)
        _age_dead_attempts(path)
        with _open(path) as product:
            restore_archive(product, **_zip_args(archive), overwrite=True)
    assert _state(target) == _state(clean)


def test_library_zip_to_zarr_of_a_ledger_archive_sets_the_layout(
    labelled_zip: Path,
) -> None:
    """The archive of a ledger store holds no schema.json, so the restore names the layout."""
    target = labelled_zip / "r.zarr"
    session = make_test_session(labelled_zip, product="r.zarr")
    zip_archive.zip_to_zarr(str(labelled_zip / "made.zip"), str(target), session=session)

    assert (schema_doc(target)["schema_version"], schema_doc(target)["layout"]) == ("v3", "ledger-v1")  # fmt: skip


_MANIFEST_10 = ".firecube/checkpoint/manifests/00000000/00000000000000000010.json"


def _entry_key(n: int, shard: int = 0) -> str:
    return f".firecube/ledger/{shard:08d}/{n:020d}.json"


def _tree(root: Path) -> dict[str, bytes | None]:
    return {p.relative_to(root).as_posix(): p.read_bytes() if p.is_file() else None for p in sorted(root.rglob("*"))}  # fmt: skip


def _damaged_ledger_archive(
    tmp_path: Path,
    source: str,
    drop: list[int],
    moved: list[int],
    extra: dict[str, bytes] | None = None,
) -> Path:
    """Archive a store of 13 ledger entries and the manifest of checkpoint 10; damage its ledger.

    `drop` removes entries, `moved` puts the entry in shard 1 instead of shard 0, `extra` adds
    keys. For `zip` the damage is in the one full archive, for `chain` in a delta that deletes
    and adds those keys.
    """
    store, full, delta = tmp_path / "s.zarr", tmp_path / "full.zip", tmp_path / "delta.zip"
    zarr.open_group(str(store), mode="w").create_array("a", data=np.arange(3.0))
    with _open(store) as product:
        adopt_product(product)
        for i in range(12):
            record = {"product": "LBL", "run_id": f"r{i}", "output_path": "", "size": 0}
            product.manager.record_run_started(**record, output_format="zarr", meta={})
            product.manager.record_run_terminal(**record, output_format="zarr", meta={}, status="complete")  # fmt: skip
        made = create_archive(product, **_zip_args(full))
        (store / "a/c/0").write_bytes(b"changed")
        create_archive(product, **_zip_args(delta), since=made.snapshot)
    with zipfile.ZipFile(full) as zf:
        assert {_entry_key(13), _MANIFEST_10} <= set(zf.namelist()), "not the store described"
        added = {_entry_key(n, 1): zf.read(_entry_key(n)) for n in moved} | (extra or {})
    gone = [_entry_key(n) for n in [*drop, *moved]]
    if source == "zip":
        _rewrite_zip(full, drop=tuple(gone), add=added)
        return full
    with zipfile.ZipFile(delta) as zf:
        marker = json.loads(zf.read("firecube-archive.json"))
    marker["deleted_keys"] = [*marker.get("deleted_keys", []), *gone]
    _rewrite_zip(delta, add={"firecube-archive.json": json.dumps(marker).encode(), **added})
    return delta


@pytest.mark.parametrize("source", ["zip", "chain"])
@pytest.mark.parametrize(
    ("drop", "moved", "refused"),
    [
        pytest.param([10], [], True, id="checkpoint_key_without_entry"),
        pytest.param(list(range(1, 14)), [], True, id="checkpoint_without_any_entry"),
        pytest.param([], [13], True, id="entry_outside_its_shard"),
        pytest.param([5], [], True, id="manifest_above_first_gap"),
        pytest.param([12], [], False, id="gap_above_every_manifest"),
    ],
)
def test_restore_refuses_a_damaged_ledger_before_any_write(
    tmp_path: Path, source: str, drop: list[int], moved: list[int], refused: bool
) -> None:
    """Names alone show the damage (rules 13, 17): refuse before the first write; a gap above passes."""
    archive = _damaged_ledger_archive(tmp_path, source, drop, moved)
    target = tmp_path / "r.zarr"
    _adopted_target(target)
    before = _tree(target)
    with _open(target) as product:
        if refused:
            with pytest.raises(FirecubeError):
                restore_archive(product, **_zip_args(archive), overwrite=True)
        else:
            restore_archive(product, **_zip_args(archive), overwrite=True)

    if refused:
        assert _tree(target) == before
        return
    with zipfile.ZipFile(tmp_path / "full.zip") as zf:
        kept = {k: zf.read(k) for k in zf.namelist() if k.startswith(".firecube/ledger/")}
    kept.pop(_entry_key(12), None)
    assert kept.items() <= _tree(target).items()


def _ledger_store(tmp_path: Path, runs: int) -> Path:
    """A store `s.zarr` whose entry 1 is its adoption and entry n+2 the run `r{n}` over slot n."""
    store = tmp_path / "s.zarr"
    zarr.open_group(str(store), mode="w").create_array("a", data=np.arange(3.0))
    with _open(store) as product:
        adopt_product(product)
        for n in range(runs):
            _record_run(product, f"r{n}", [[n, n]])
    return store


def _archive_of(store: Path, archive: Path, **kwargs: Any) -> Any:
    with _open(store) as product:
        return create_archive(product, **_zip_args(archive), **kwargs)


@pytest.mark.parametrize("runs", [10, 25])
def test_restore_answers_from_the_restored_ledger_not_an_archived_checkpoint(
    tmp_path: Path, runs: int
) -> None:
    """Entry 10 says `r8` failed while the archive's checkpoint still covers it; the ledger decides."""
    archive, target = tmp_path / "full.zip", tmp_path / "r.zarr"
    _archive_of(_ledger_store(tmp_path, runs), archive)
    with zipfile.ZipFile(archive) as zf:
        entry = json.loads(zf.read(_entry_key(10)))
        assert any(k.startswith(".firecube/checkpoint/manifests/") for k in zf.namelist())
    assert (entry["kind"], entry["run_id"]) == ("complete", "r8")
    _rewrite_zip(archive, add={_entry_key(10): json.dumps({**entry, "kind": "failed"}).encode()})
    with _open(target) as product:
        restore_archive(product, **_zip_args(archive))

    assert _state(target)[2] == {"g": [[0, 8], [9, runs]]}
    manifests = [int(p.stem) for p in (target / ".firecube/checkpoint/manifests").rglob("*.json")]
    assert all(n > runs + 1 for n in manifests), "a checkpoint of the archive was restored"


def test_restore_drops_a_hint_above_a_gap_and_the_restore_takes_the_gap(
    tmp_path: Path,
) -> None:
    """Hint 10 with entry 5 and every manifest gone: the ledger rules give the first missing number to the next writer."""
    archive, target = tmp_path / "full.zip", tmp_path / "r.zarr"
    _archive_of(_ledger_store(tmp_path, 12), archive)
    with zipfile.ZipFile(archive) as zf:
        assert ".firecube/checkpoint/_hint.json" in zf.namelist()
    _rewrite_zip(archive, drop=(_entry_key(5), _MANIFEST_10), add={})
    with _open(target) as product:
        restore_archive(product, **_zip_args(archive))

    own = [e["n"] for e in ledger_entries(target) if e["run_id"].startswith("archive-restore-")]
    assert own == [5]
    assert not (target / ".firecube/checkpoint/_hint.json").exists()
    _add_run(target, "next")
    numbers = sorted(e["n"] for e in ledger_entries(target))
    assert numbers == list(range(1, len(numbers) + 1))


def test_restore_of_a_long_ledger_commits_a_checkpoint_that_answers_as_the_source(
    tmp_path: Path,
) -> None:
    """25 runs restore without a checkpoint (the restore's commit folds one past 2K entries)."""
    store, archive, target = _ledger_store(tmp_path, 25), tmp_path / "full.zip", tmp_path / "r.zarr"
    _archive_of(store, archive)
    with _open(target) as product:
        restore_archive(product, **_zip_args(archive))

    manifests = [int(p.stem) for p in (target / ".firecube/checkpoint/manifests").rglob("*.json")]
    assert manifests and max(manifests) >= 26
    assert _state(target)[2:4] == _state(store)[2:4]


def test_remote_tensogram_root_write_keeps_the_restores_own_control_plane(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The root write of a remote restore must not clear marker, claim, run.json or guard files.

    The remote path is forced on the local driver; its clearing goes through the session.
    """
    from firecube.core.zarr.io import ZarrIO

    src, arc, target = tmp_path / "src.zarr", tmp_path / "a.tgm", tmp_path / "r.zarr"
    for path in (src, target):
        xr.Dataset({"a": ("time", np.arange(40.0))}).to_zarr(path, zarr_format=3, encoding={"a": {"chunks": (1,)}})  # fmt: skip
    _add_run(src, "source-run", [[0, 4]])
    _add_run(target, "old-run")
    with _open(src) as product:
        zarr_to_tgm(str(src), str(arc), session=product.session)

    def control_files() -> dict[str, int]:
        paths = [p for p in (target / ".firecube").rglob("*") if p.is_file()]
        found = {p.relative_to(target).as_posix(): p for p in paths}
        return {k: p.stat().st_ino if p.name == ".firecube-claims.lock" else 0 for k, p in found.items() if p.name == ".firecube-claims.lock" or "/attempts/" in k or "/claims/" in k or (k.endswith("/run.json") and "archive-restore-" in k)}  # fmt: skip

    seen: list[tuple[dict[str, int], dict[str, int]]] = []
    real = ZarrIO.write_dataset

    def watched(self: Any, *args: Any, **kwargs: Any) -> Any:
        before = control_files()
        result = real(self, *args, **kwargs)
        seen.append((before, control_files()))
        return result

    monkeypatch.setattr("firecube.core.archive.tensogram.restore.is_remote_target", lambda _t: True)
    monkeypatch.setattr(ZarrIO, "write_dataset", watched)
    with _open(target) as product:
        restore_archive(product, archive=arc.as_uri(), archive_path=str(arc), archive_format="tensogram", overwrite=True)  # fmt: skip

    before, after = seen[0]
    assert {k.split("/")[1] for k in before} >= {"attempts", "claims", "runs"}
    assert any(k.endswith(".firecube-claims.lock") for k in before)
    assert before.items() <= after.items(), "the root write removed or replaced control-plane state"
    assert [json.loads(p.read_text())["status"] for p in (target / ".firecube/runs").glob("archive-restore-*/run.json")] == ["complete"]  # fmt: skip
    assert _state(target)[2] == {"g": [[0, 5]]}


@pytest.mark.parametrize("source", ["zip", "chain"])
def test_restore_never_replaces_the_targets_guard_file(tmp_path: Path, source: str) -> None:
    """An archive that carries `.firecube/.firecube-claims.lock` leaves the target's guard file as it is."""
    guard_key = ".firecube/.firecube-claims.lock"
    archive = _damaged_ledger_archive(
        tmp_path, source, [], [], {guard_key: b"archived guard bytes"}
    )
    target = tmp_path / "r.zarr"
    _adopted_target(target)
    guard = target / guard_key
    before = (guard.stat().st_ino, guard.read_bytes())
    with _open(target) as product:
        restore_archive(product, **_zip_args(archive), overwrite=True)

    assert (guard.stat().st_ino, guard.read_bytes()) == before


_KILLED_RESTORE = """\
import json, os, sys
from pathlib import Path
from firecube.core.product.open import open_product
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.archive import restore_archive
spec = json.loads(sys.argv[1])
real, hits = getattr(StorageSession, spec["method"]), []
def watched(self, uri, *args, **kwargs):
    out = real(self, uri, *args, **kwargs)
    if uri.to_str().startswith(spec["prefix"]):
        hits.append(1)
        if len(hits) == spec["nth"]:
            os._exit(71)
    return out
setattr(StorageSession, spec["method"], watched)
if spec["stale_key"]:
    import firecube.core.archive.zip.backup_chain as backup_chain
    prepare = backup_chain._prepare_target
    def prepare_then_seed(target_path, **kwargs):
        prepare(target_path, **kwargs)
        stale = target_path / spec["stale_key"]
        stale.parent.mkdir(parents=True, exist_ok=True)
        stale.write_bytes(b"stale chunk")
    backup_chain._prepare_target = prepare_then_seed
uri = StorageUri.from_local_path(Path(spec["target"]))
with open_product(uri, format="zarr", product_name="LBL", require_label=False) as product:
    restore_archive(product, archive=spec["archive"], archive_path=spec["path"], archive_format="zip")
"""


def _restore_killed(
    archive: Path, target: Path, method: str, key_prefix: str, nth: int, stale_key: str = ""
) -> int:
    """Restore `archive` in a child that exits 71 after the `nth` call of `method` under `key_prefix`.

    A restore into a non-empty target needs --overwrite and then clears it, so a key a delta
    deletes can only appear after the preflight. `stale_key` writes one then, as a concurrent write.
    """
    spec = {"method": method, "prefix": f"{target.as_uri()}/{key_prefix}", "nth": nth}
    spec["stale_key"] = stale_key
    spec |= {"target": str(target), "archive": archive.as_uri(), "path": str(archive)}
    env = {
        **os.environ,
        "PYTHONPATH": str(Path(firecube.__file__).parents[1]),
    }  # the code under test
    argv = [sys.executable, "-c", _KILLED_RESTORE, json.dumps(spec)]
    return subprocess.run(argv, capture_output=True, text=True, env=env).returncode


def test_chain_restore_killed_after_each_ledger_put_shows_no_coverage_until_the_last(
    tmp_path: Path,
) -> None:
    """The ledger goes last and from the highest entry down: no killed restore shows a partial history."""
    store, full, delta = _ledger_store(tmp_path, 3), tmp_path / "full.zip", tmp_path / "delta.zip"
    made = _archive_of(store, full)
    _add_run(store, "late", [[10, 10]])
    _archive_of(store, delta, since=made.snapshot)
    ledger = set()
    for path in (full, delta):
        with zipfile.ZipFile(path) as zf:
            ledger |= {n for n in zf.namelist() if n.startswith(".firecube/ledger/")}
    for nth in range(1, len(ledger) + 1):
        target = tmp_path / f"killed-{nth}.zarr"
        assert _restore_killed(delta, target, "put_bytes", ".firecube/ledger/", nth) == 71
        assert _state(target)[2] == ({} if nth < len(ledger) else _state(store)[2]), nth


def test_chain_restore_killed_at_a_payload_deletion_leaves_no_coverage_over_it(
    tmp_path: Path,
) -> None:
    """A delta deletes a chunk the target held: the deletion comes before the ledger is readable."""
    store, full, delta = tmp_path / "s.zarr", tmp_path / "full.zip", tmp_path / "delta.zip"
    for group in (None, "g"):
        xr.Dataset({"a": ("time", np.arange(40.0))}).to_zarr(store, group=group, mode="a", zarr_format=3, encoding={"a": {"chunks": (1,)}})  # fmt: skip
    _add_run(store, "r", [[0, 9]])
    made = _archive_of(store, full)
    with _open(store) as product:
        manager = product.manager
        manager.delete_spans(manager.list_spans(product="LBL"), force=True, yes_i_really_mean_it=True, update_state=False, time_dim_name="time")  # fmt: skip
        create_archive(product, **_zip_args(delta), since=made.snapshot)
    with zipfile.ZipFile(delta) as zf:
        assert "g/a/c/0" in json.loads(zf.read("firecube-archive.json"))["deleted_keys"]
    target = tmp_path / "r.zarr"

    assert _restore_killed(delta, target, "delete_literal", "g/a/c/0", 1, "g/a/c/0") == 71
    assert not (target / "g/a/c/0").exists()
    assert _state(target)[2] == {}


def test_tensogram_replay_keeps_the_archived_run_times(
    tmp_path: Path,
) -> None:
    """The restored run reports when it was ingested, not when it was restored."""
    src, arc, target = tmp_path / "src.zarr", tmp_path / "a.tgm", tmp_path / "r.zarr"
    xr.Dataset({"a": ("time", np.arange(40.0))}).to_zarr(src, zarr_format=3, encoding={"a": {"chunks": (1,)}})  # fmt: skip
    _add_run(src, "data", [[0, 4]])

    def times(product: Any) -> tuple[float | None, ...]:
        run = next(r for r in product.manager.list_runs(product="LBL") if r.run_id == "data")
        return run.started_at, run.updated_at, run.completed_at

    with _open(src) as product:
        zarr_to_tgm(str(src), str(arc), session=product.session)
        archived = times(product)
    time.sleep(0.05)
    with _open(target) as product:
        restore_archive(product, archive=arc.as_uri(), archive_path=str(arc), archive_format="tensogram")  # fmt: skip
        assert times(product) == archived


def _full_and_delta(tmp_path: Path) -> tuple[Path, Path]:
    """A labelled store archived once in full and once as a delta; return both archives."""
    store, full, delta = tmp_path / "p.zarr", tmp_path / "f.zip", tmp_path / "i.zip"
    xr.Dataset({"t": (("x",), np.arange(4.0))}).to_zarr(store, zarr_format=3)
    target, runner = ["--target", store.as_uri()], CliRunner()
    adopt = ["adopt", *target, "--product-name", "p.zarr", "--yes-i-really-mean-it"]
    assert runner.invoke(cli, adopt).exit_code == 0
    created = runner.invoke(cli, ["archive", "create", *target, "--archive", full.as_uri()])
    since = created.output.split("Snapshot: ")[1].split()[0]
    (store / "t/c/0").write_bytes(b"re-ingested chunk")
    create = ["archive", "create", *target, "--archive", delta.as_uri(), "--since", since]
    assert runner.invoke(cli, create).exit_code == 0
    return full, delta


@pytest.mark.parametrize("source", ["zip", "chain"])
def test_zip_restore_into_a_non_empty_directory_is_refused_and_writes_nothing(
    tmp_path: Path, source: str
) -> None:
    """Only a bare `.firecube` directory may hold the target without --overwrite."""
    full, delta = _full_and_delta(tmp_path)
    archive = full if source == "zip" else delta
    target = tmp_path / "r.zarr"
    target.mkdir()
    (target / "precious.txt").write_text("keep me")
    before = _tree(target)

    restore = ["archive", "restore", "--archive", archive.as_uri(), "--target", target.as_uri()]
    result = CliRunner().invoke(cli, restore)

    assert result.exit_code == 1, result.output
    assert _tree(target) == before, "a refused restore wrote into the directory"
    assert (target / "precious.txt").read_text() == "keep me"


def test_zip_restore_dry_run_reports_a_non_empty_directory_refusal(tmp_path: Path) -> None:
    full, _ = _full_and_delta(tmp_path)
    target = tmp_path / "r.zarr"
    target.mkdir()
    (target / "precious.txt").write_text("keep me")

    with _open(target, "p.zarr") as product:
        before = _tree(target)
        with pytest.raises((ArchiveConversionError, FileExistsError)):
            restore_archive(product, **_zip_args(full), dry_run=True)
        assert _tree(target) == before

    assert (target / "precious.txt").read_text() == "keep me"


def test_zip_restore_into_a_directory_holding_only_firecube_still_runs(tmp_path: Path) -> None:
    """Control: a bare `.firecube/` is the one non-empty directory the restore accepts."""
    full, _ = _full_and_delta(tmp_path)
    target = tmp_path / "r.zarr"
    (target / ".firecube").mkdir(parents=True)

    restore = ["archive", "restore", "--archive", full.as_uri(), "--target", target.as_uri()]
    result = CliRunner().invoke(cli, restore)

    assert result.exit_code == 0, result.output
    assert (target / "zarr.json").is_file()
