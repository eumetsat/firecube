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

"""Maintenance ops acquire write claims before mutating product state."""

from __future__ import annotations

import dataclasses
import json
import time
import zipfile
from collections.abc import Callable
from contextlib import ExitStack, nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar, cast
from unittest.mock import Mock

import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner, Result

from firecube.cli._errors import render
from firecube.cli.main import cli
from firecube.core.archive.tensogram import restore as tgm_restore
from firecube.core.archive.tensogram.converter import zarr_to_tgm
from firecube.core.archive.zip import archive as zip_archive
from firecube.core.controlplane import ChunkManager, SpanInfo
from firecube.core.controlplane.claims import FilesystemClaimService
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.controlplane.repo import ManifestRepository
from firecube.core.controlplane.types import (
    EVENT_MAINTENANCE_COMPLETED,
    EVENT_MAINTENANCE_STARTED,
    EVENT_RECORD_UPSERT,
    MAINTENANCE_OP_SCRUB,
    SCHEMA_VERSION,
    DeletionPlan,
    SpanCoverage,
    WriteDomain,
    exclusive_maintenance_domain,
)
from firecube.core.errors import (
    ExclusiveMaintenanceRefusedError,
    FirecubeError,
    ManifestError,
    ProductUnderMaintenanceError,
)
from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreAtomicWriter, ObstoreFilesystem
from firecube.core.index_spec import IndexSpec, IntegerAxis, RegularTimeAxis
from firecube.core.product.identity import ProductIdentity
from firecube.core.product.open import open_product
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.scrub import run_scrub
from firecube.ingestor.registry import loader as ingestor_loader
from firecube.ingestor.runtime.index_record import rebuild_index_record
from firecube.maintenance._run import MaintenanceRun
from firecube.maintenance.archive import ArchiveClaimError, create_archive, restore_archive
from tests.helpers.cli_hints import run_hint
from tests.helpers.maintenance import hold_exclusive_maintenance
from tests.helpers.runs import age_run
from tests.helpers.storage import make_test_binding, make_test_session, stamp_test_label
from tests.unit._helpers.counting_fs import count_driver_requests

pytestmark = pytest.mark.integration


def _claim_records(root: Path) -> list[Path]:  # the permanent guard file is no record
    return [p for p in (root / ".firecube" / "claims").glob("*") if p.name != GUARD_FILE_NAME]


def _local_env(tmp_path: Path) -> dict[str, str]:
    return {"FIRECUBE_STORAGE_TYPE": "local", "FIRECUBE_TARGET_PATH": str(tmp_path)}


def _open(tmp_path: Path, name: str):
    return open_product(
        (tmp_path / name).as_uri(),
        format="zarr",
        driver=StorageDriverConfig(driver="fsspec"),
        product_name=name,
        require_label=False,
    )


def _claim_domain(product: str, group: str = "F024") -> WriteDomain:
    return WriteDomain(product=product, category="zarr_append", name=group)


# The admission reads `zarr_append` per stored group: the root always, `F024` only once stored.
_ROOT = "/"


def _claiming_manager(tmp_path: Path, product: str = "product.zarr", fs=False) -> ChunkManager:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    binding = make_test_binding(tmp_path, product=product)
    return ChunkManager(binding=binding, workspace=workspace, filesystem=FsspecFilesystem(binding) if fs else None)  # fmt: skip


def _sample_chunk(product: str) -> SpanInfo:
    return SpanInfo(
        key="F024/FWI/c/0/0/0",
        product=product,
        chunk_type="chunk",
        size=1,
        timestamp=time.time(),
        manifest_path="",
    )


def _sample_span(product: str) -> SpanInfo:
    return SpanInfo(
        key="span-run-1-batch-1-F024",
        product=product,
        chunk_type="span",
        size=0,
        timestamp=time.time(),
        manifest_path="",
        meta={"group": "F024", "run_id": "run-1", "batch_id": "batch-1"},
        record={
            "span": {
                "arrays": ["F024/FWI"],
                "time_index_ranges": [[0, 0]],
                "aligned": True,
            }
        },
    )


def _make_archive(source_zarr: Path, archive_path: Path, group: str | None = "F024") -> None:
    dataset = xr.Dataset(
        {
            "FWI": (
                ["timestamp", "lat", "lon"],
                np.random.default_rng(7).random((2, 2, 2)).astype("float32"),
            )
        },
        coords={
            "timestamp": np.arange(2),
            "lat": np.linspace(-1.0, 1.0, 2, dtype="float32"),
            "lon": np.linspace(0.0, 1.0, 2, dtype="float32"),
        },
    )
    dataset.to_zarr(source_zarr, group=group)
    zarr_to_tgm(str(source_zarr), str(archive_path), group=group)


def _assert_clear_hint_runs_without_abandon(message: str) -> None:
    run_hint(message, "firecube chunks claims clear", "--yes-i-really-mean-it")
    assert "firecube chunks runs abandon" not in message


def _assert_owner_abandon_hint_runs(message: str, root: str) -> None:
    assert f"--target {root} --run-id running-ingest" in message
    assert "or abandon run running-ingest (status: started)," in message
    run_hint(message, "firecube chunks claims clear", "--yes-i-really-mean-it")
    run_hint(message, "firecube chunks runs abandon", "--dry-run")


def _assert_claim_facts(
    error: ArchiveClaimError, root: Path, *, owner: str, recovery: list[str], run_id: str = ""
):
    context, domain = error.context, _claim_domain(error.product, _ROOT).identifier
    assert (context.product_uri, context.claim_domain, context.claim_owner) == (
        root.as_uri(), domain, owner,
    )  # fmt: skip
    assert [op.name for op in error.recovery] == recovery
    assert {op.arguments["target"] for op in error.recovery} == {root.as_uri()}
    assert error.recovery[0].arguments["domain_id"] == domain
    assert all(op.arguments["run_id"] == run_id for op in error.recovery[1:])


def test_execute_deletion_aborts_when_product_has_active_writer_claim(tmp_path: Path) -> None:
    product = "product.zarr"
    manager = _claiming_manager(tmp_path)
    claim = manager.acquire_claim(
        product=product,
        domain=_claim_domain(product, _ROOT),
        owner_id="running-ingest:F024",
    )
    try:
        plan = DeletionPlan(
            chunks=[_sample_chunk(product)],
            total_size=1,
            products_affected={product},
            manifest_files=set(),
        )

        with pytest.raises(ManifestError) as excinfo:
            manager.execute_deletion(
                plan,
                delete_storage=True,
                delete_manifest=False,
                dry_run=False,
            )

        claims = manager.held_claims(product=product)
        assert [info.domain for info in claims] == [_claim_domain(product, _ROOT).identifier]
        assert "ChunkManager.clear_claim" in str(excinfo.value)
        _assert_clear_hint_runs_without_abandon(render(excinfo.value))
    finally:
        claim.release()
        manager.close()


def test_execute_deletion_names_abandon_for_a_recorded_owner(tmp_path: Path) -> None:
    product, manager = "product.zarr", _claiming_manager(tmp_path)
    manager.record_run_started(
        product=product, run_id="running-ingest", output_path="", output_format="zarr",
        size=0, meta={},
    )  # fmt: skip
    claim = manager.acquire_claim(
        product=product, domain=_claim_domain(product, _ROOT), owner_id="running-ingest:F024"
    )
    plan = DeletionPlan([_sample_chunk(product)], 1, {product}, set())
    try:
        with pytest.raises(ManifestError) as excinfo:
            manager.execute_deletion(
                plan, delete_storage=True, delete_manifest=False, dry_run=False
            )
        assert "p.chunks.runs.abandon" in str(excinfo.value)
        _assert_owner_abandon_hint_runs(render(excinfo.value), manager.get_product_root(product))
    finally:
        claim.release()
        manager.close()


def test_delete_spans_aborts_when_product_has_active_writer_claim(tmp_path: Path) -> None:
    product = "product.zarr"
    manager = _claiming_manager(tmp_path)
    claim = manager.acquire_claim(
        product=product,
        domain=_claim_domain(product, _ROOT),
        owner_id="running-ingest:F024",
    )
    try:
        with pytest.raises(ManifestError) as excinfo:
            manager.delete_spans([_sample_span(product)], dry_run=False)

        claims = manager.held_claims(product=product)
        assert [info.domain for info in claims] == [_claim_domain(product, _ROOT).identifier]
        _assert_clear_hint_runs_without_abandon(render(excinfo.value))
    finally:
        claim.release()
        manager.close()


def test_scrub_aborts_when_product_has_active_writer_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    product = "product.zarr"
    manager = _claiming_manager(tmp_path, product=product)
    claim = manager.acquire_claim(
        product=product,
        domain=_claim_domain(product, _ROOT),
        owner_id="running-ingest:F024",
    )
    session = make_test_session(tmp_path, product=product)

    # scrub uses validate_group_with_fs (fs-aware seam) — mock that.
    monkeypatch.setattr(
        "firecube.core.zarr.scrub.validate_group_with_fs",
        lambda *args, **kwargs: SimpleNamespace(extra_chunks=[f"{product}/F024/FWI/c/0/0/0"]),
    )
    monkeypatch.setattr(
        ChunkManager,
        "list_spans",
        lambda self, *args, **kwargs: [_sample_chunk(product)],
    )

    try:
        with pytest.raises(ManifestError) as excinfo:
            run_scrub(session, "F024")
        _assert_clear_hint_runs_without_abandon(render(excinfo.value))
    finally:
        claim.release()
        manager.close()


def _restore_with_claimed_target(
    tmp_path: Path, check: Callable[[str], None], *, record_owner: bool = False
) -> None:
    """Run a refused restore, then `check` its output while the claim is still held."""
    runner = CliRunner()
    env = _local_env(tmp_path)
    source_zarr = tmp_path / "source.zarr"
    archive_path = tmp_path / "archive.tgm"
    restored = tmp_path / "restored.zarr"
    _make_archive(source_zarr, archive_path)

    manager = _claiming_manager(tmp_path)
    if record_owner:
        manager.record_run_started(
            product="restored.zarr", run_id="running-ingest", output_path="", output_format="zarr",
            size=0, meta={},
        )  # fmt: skip
    claim = manager.acquire_claim(
        product="restored.zarr",
        domain=_claim_domain("restored.zarr", _ROOT),
        owner_id="running-ingest:F024",
    )
    try:
        result = runner.invoke(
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
        assert result.exit_code != 0
        check(result.output)
    finally:
        claim.release()
        manager.close()


def test_archive_restore_aborts_when_product_has_active_writer_claim(tmp_path: Path) -> None:
    _restore_with_claimed_target(tmp_path, _assert_clear_hint_runs_without_abandon)


def test_archive_restore_names_abandon_for_a_recorded_owner(tmp_path: Path) -> None:
    root = StorageUri.from_local_path(tmp_path / "restored.zarr").to_str()
    _restore_with_claimed_target(
        tmp_path, lambda out: _assert_owner_abandon_hint_runs(out, root), record_owner=True
    )


def _zip_create_with_control_plane(tmp_path: Path):
    src = tmp_path / "s.zarr"
    (src / ".firecube").mkdir(parents=True, exist_ok=True)
    (src / ".firecube" / "schema.json").write_text("{}")
    (src / "zarr.json").write_text('{"zarr_format": 3, "node_type": "group"}')
    cmd = f"archive create --target {src.as_uri()} --archive {tmp_path.as_uri()}/out.zip"
    cmd += " --archive-format zip"
    return CliRunner().invoke(cli, cmd.split(), env=_local_env(tmp_path))


def test_archive_create_aborts_when_product_has_active_writer_claim(tmp_path: Path) -> None:
    manager = _claiming_manager(tmp_path, product="s.zarr")
    claim = manager.acquire_claim(
        product="s.zarr", domain=_claim_domain("s.zarr", _ROOT), owner_id="w"
    )
    try:
        result = _zip_create_with_control_plane(tmp_path)
        assert result.exit_code != 0
        _assert_clear_hint_runs_without_abandon(result.output)
    finally:
        claim.release()
    assert not (tmp_path / "out.zip").exists()


def test_archive_refusal_after_a_lost_race_names_clear_once(tmp_path, monkeypatch):
    manager = _claiming_manager(tmp_path, product="s.zarr")
    domain = WriteDomain(product="s.zarr", category="maintenance", name="archive_create")
    stamp_test_label(tmp_path / "s.zarr", "s.zarr")  # the rival's first claim would stamp it
    rival: list[Any] = []

    def rival_arrives(_self, *_a, **_k):
        if not rival:
            rival.append(None)
            rival[0] = manager.acquire_claim(product="s.zarr", domain=domain, owner_id="other")

    _wrap(monkeypatch, ManifestRepository, "acquire_claim", before=rival_arrives)
    result = _zip_create_with_control_plane(tmp_path)
    rival[0].release()
    assert result.output.count(f"--domain {domain.identifier}") == 1, result.output


def test_archive_create_keeps_archive_error_and_releases_claim(tmp_path, monkeypatch):
    monkeypatch.setattr(zip_archive, "zarr_to_zip", Mock(side_effect=ValueError("archive boom")))
    monkeypatch.setattr(ChunkManager, "record_maintenance_failed", Mock(side_effect=OSError("rec")))
    result = _zip_create_with_control_plane(tmp_path)
    assert result.exit_code != 0
    assert "archive boom" in result.output
    assert _claim_records(tmp_path / "s.zarr") == []


def _restore_state(tmp_path: Path) -> tuple[list[str], list[str]]:
    manager = _claiming_manager(tmp_path, product="restored.zarr")
    try:
        runs = manager.list_runs(product="restored.zarr")
        return (
            [c.domain for c in manager.held_claims(product="restored.zarr")],
            [r.status for r in runs if r.run_id.startswith("archive-restore-")],
        )
    finally:
        manager.close()


def _restore_records(tmp_path: Path) -> list[str]:
    """The status in each run.json of an archive restore, whether or not a listing shows the run."""
    runs = (tmp_path / "restored.zarr" / ".firecube" / "runs").glob("archive-restore-*/run.json")
    return [json.loads(path.read_text())["status"] for path in runs]


def _overwrite_restore(
    tmp_path: Path, kind: str, monkeypatch, on_write: Callable[[], None], *, library: bool = False
):
    """Run an overwrite restore, by the command or (`library`) by `restore_archive`; `on_write`
    runs after each archive write and after the restore function returns."""
    src, target, archive = (
        tmp_path / "source.zarr",
        tmp_path / "restored.zarr",
        tmp_path / f"a.{kind}",
    )
    if kind == "tgm":
        _make_archive(src, archive, group=None)
    else:
        zarr.open_group(str(src), mode="w").create_array("a", data=np.arange(6.0))
        with zipfile.ZipFile(archive, "w") as zf:
            for p in filter(Path.is_file, src.rglob("*")):
                zf.write(p, p.relative_to(src).as_posix())
    zarr.open_group(str(target), mode="w").create_array("old", data=np.arange(3.0))
    writer = (
        (StorageSession, "put_bytes") if kind == "zip" else (tgm_restore, "_restore_data_message")
    )
    entry = (zip_archive, "zip_to_zarr") if kind == "zip" else (tgm_restore, "tgm_to_zarr")

    def spy_on(original):
        def spy(*a, **k):
            result = original(*a, **k)
            on_write()
            return result

        return spy

    for owner, name in (writer, entry):
        monkeypatch.setattr(owner, name, spy_on(getattr(owner, name)))
    if library:
        with _open(tmp_path, "restored.zarr") as product:
            return restore_archive(
                product,
                archive=archive.as_uri(),
                archive_path=str(archive),
                archive_format="zip" if kind == "zip" else "tensogram",
                overwrite=True,
            )
    args = ["archive", "restore", "--archive", archive.as_uri(), "--target", target.as_uri()]
    args += ["--overwrite", "--yes-i-really-mean-it", "--storage-type", "local"]
    args += ["--product-name", "restored.zarr"]
    return CliRunner().invoke(cli, [*args, "--storage-driver", "fsspec"], env=_local_env(tmp_path))


ROUTES = [False, pytest.param(True, marks=pytest.mark.contract)]


@pytest.mark.parametrize("lib", ROUTES, ids=["cli", "library"])
@pytest.mark.parametrize("kind", ["zip", "tgm"])
def test_overwrite_restore_holds_its_claim_and_run_while_writing(tmp_path, monkeypatch, kind, lib):
    states = []
    on_write = lambda: states.append(_restore_state(tmp_path))  # noqa: E731
    _overwrite_restore(tmp_path, kind, monkeypatch, on_write, library=lib)
    domain = exclusive_maintenance_domain("restored.zarr")
    assert len(states) >= 2, states
    assert all(state == ([domain.identifier], ["started"]) for state in states), states


@pytest.mark.parametrize("kind", ["zip", "tgm"])
def test_interrupted_overwrite_restore_records_the_run_failed_and_frees_the_claim(
    tmp_path, monkeypatch, kind
):
    def interrupt() -> None:
        raise KeyboardInterrupt

    result = cast("Result", _overwrite_restore(tmp_path, kind, monkeypatch, interrupt))
    assert result.exit_code == 130, result.output
    assert _restore_state(tmp_path) == ([], [])  # no ledger number: the listing leaves it out
    assert _restore_records(tmp_path) == ["failed"]


@pytest.mark.parametrize("lib", ROUTES, ids=["cli", "library"])
def test_restore_stops_its_claim_heartbeat(tmp_path, monkeypatch, lib):
    kwdefaults = FilesystemClaimService.__init__.__kwdefaults__
    monkeypatch.setitem(kwdefaults, "heartbeat_interval_s", 1)
    handles, acquire = [], ChunkManager.acquire_claim

    def spy(self, *a, **k):
        handles.append(acquire(self, *a, **k))
        return handles[-1]

    monkeypatch.setattr(ChunkManager, "acquire_claim", spy)
    _make_archive(tmp_path / "source.zarr", tmp_path / "a.tgm")
    args = ["archive", "restore", "--archive", (tmp_path / "a.tgm").as_uri()]
    args += ["--target", (tmp_path / "r.zarr").as_uri(), "--storage-type", "local"]
    args += ["--product-name", "r.zarr"]
    try:
        if lib:
            with _open(tmp_path, "r.zarr") as product:
                restore_archive(
                    product,
                    archive=(tmp_path / "a.tgm").as_uri(),
                    archive_path=str(tmp_path / "a.tgm"),
                    archive_format="tensogram",
                )
        else:
            result = CliRunner().invoke(
                cli, [*args, "--storage-driver", "fsspec"], env=_local_env(tmp_path)
            )
            assert result.exit_code == 0, result.output
        time.sleep(2.5)
        assert _claim_records(tmp_path / "r.zarr") == []
    finally:
        for handle in handles:
            handle.release()


@pytest.mark.contract
@pytest.mark.parametrize("kind", ["zip", "tgm"])
def test_restore_archive_interrupt_records_the_run_failed_and_frees_claim(
    tmp_path, monkeypatch, kind
):
    interrupt = Mock(side_effect=KeyboardInterrupt)
    with pytest.raises(KeyboardInterrupt):
        _overwrite_restore(tmp_path, kind, monkeypatch, interrupt, library=True)
    assert _restore_state(tmp_path) == ([], [])  # no ledger number: the listing leaves it out
    assert _restore_records(tmp_path) == ["failed"]


@pytest.mark.contract
def test_create_archive_refuses_an_active_writer_claim_and_records_no_run(tmp_path):
    (tmp_path / "s.zarr" / ".firecube").mkdir(parents=True)
    (tmp_path / "s.zarr" / ".firecube" / "schema.json").write_text("{}")
    out = tmp_path / "out.zip"
    manager = _claiming_manager(tmp_path, product="s.zarr")
    claim = manager.acquire_claim(
        product="s.zarr", domain=_claim_domain("s.zarr", _ROOT), owner_id="w"
    )
    try:
        with pytest.raises(ArchiveClaimError) as refused, _open(tmp_path, "s.zarr") as product:
            create_archive(
                product, archive=out.as_uri(), archive_path=str(out), archive_format="zip"
            )
        runs = manager.list_runs(product="s.zarr")
    finally:
        claim.release()
        manager.close()
    assert (refused.value.product, refused.value.operation) == ("s.zarr", "archive_create")
    _assert_claim_facts(refused.value, tmp_path / "s.zarr", owner="w", recovery=["clear_claim"])
    assert not out.exists()
    assert [r.run_id for r in runs if r.run_id.startswith("archive-create-")] == []


@pytest.mark.contract
def test_restore_archive_refusal_carries_claim_facts_and_recovery(tmp_path):
    manager = _claiming_manager(tmp_path, product="r.zarr")
    manager.record_run_started(
        product="r.zarr", run_id="running-ingest", output_path="", output_format="zarr",
        size=0, meta={},
    )  # fmt: skip
    owner = "running-ingest:F024"
    claim = manager.acquire_claim(
        product="r.zarr", domain=_claim_domain("r.zarr", _ROOT), owner_id=owner
    )
    try:
        with pytest.raises(ArchiveClaimError) as refused, _open(tmp_path, "r.zarr") as product:
            restore_archive(
                product,
                archive=(tmp_path / "a.zip").as_uri(),
                archive_path=str(tmp_path / "a.zip"),
                archive_format="zip",
            )
    finally:
        claim.release()
        manager.close()
    _assert_claim_facts(
        refused.value, tmp_path / "r.zarr", owner=owner, run_id="running-ingest",
        recovery=["clear_claim", "abandon_run"],
    )  # fmt: skip


@pytest.mark.contract
def test_create_archive_of_a_plain_store_takes_no_claim_and_writes_nothing_to_it(tmp_path):
    source = tmp_path / "plain.zarr"
    zarr.open_group(str(source), mode="w").create_array("a", data=np.arange(6.0))
    out = tmp_path / "out.zip"
    tree = {p.relative_to(source): p.read_bytes() for p in source.rglob("*") if p.is_file()}
    with _open(tmp_path, "plain.zarr") as product:
        result = create_archive(
            product, archive=out.as_uri(), archive_path=str(out), archive_format="zip"
        )
    assert result.run_id is None and out.exists() and not (source / ".firecube").exists()
    assert {p.relative_to(source): p.read_bytes() for p in source.rglob("*") if p.is_file()} == tree


# --- exclusive maintenance claim: acquirer and the checks of recorded writers ---

GATED = "gate.zarr"
MAINT = "maint-run"


def _exclusive() -> str:
    return exclusive_maintenance_domain(GATED).identifier


def _run_events(tmp_path: Path, prefix: str = "") -> dict[str, list[str]]:
    """Map each run directory of the product to its `run_*` event types, in order."""
    runs = tmp_path / GATED / ".firecube" / "runs"
    return {
        d.name: [
            json.loads(line)["event_type"]
            for f in sorted(d.glob("events-*.jsonl"))
            for line in f.read_text().splitlines()
            if line
        ]
        for d in sorted(runs.glob(f"{prefix}*"))
    }


def _start(manager: ChunkManager, run_id: str) -> None:
    manager.record_run_started(
        product=GATED, run_id=run_id, output_path="", output_format="zarr", size=0, meta={}
    )


def _wrap(monkeypatch, cls, name, *, before=None, after=None) -> None:
    """Run `before(self, *a, **k)` and `after(self, *a, **k)` around a method of `cls`."""
    real = getattr(cls, name)

    def wrapper(self, *a, **k):
        if before:
            before(self, *a, **k)
        result = real(self, *a, **k)
        if after:
            after(self, *a, **k)
        return result

    monkeypatch.setattr(cls, name, wrapper)


@pytest.fixture
def pair(tmp_path):
    """Two control-plane managers over one product, as two processes would hold."""
    managers = _claiming_manager(tmp_path, GATED), _claiming_manager(tmp_path, GATED)
    yield managers
    for manager in managers:
        manager.close()


@pytest.mark.contract
@pytest.mark.parametrize("cached_listing", [False, True], ids=["fresh", "after-cached-listing"])
def test_exclusive_acquire_refuses_a_started_run_and_leaves_no_claim(
    pair, tmp_path, cached_listing
):
    acquirer, writer = pair
    with acquirer.repo.run_entries_cache_scope():
        if cached_listing:
            assert acquirer.list_runs(product=GATED) == []
        _start(writer, "live-writer")
        if cached_listing:
            assert acquirer.list_runs(product=GATED) == []  # the warmed listing is stale
        with (
            pytest.raises(ExclusiveMaintenanceRefusedError) as refused,
            hold_exclusive_maintenance(acquirer, GATED, MAINT),
        ):
            pass
    assert refused.value.runs == ("live-writer",)
    assert _claim_records(tmp_path / GATED) == []


@pytest.mark.contract
def test_unreadable_exclusive_claim_refuses_a_writer_start_and_fails_its_run(
    pair, tmp_path, monkeypatch
):
    holder, writer = pair
    real_read = FsspecFilesystem.read_snapshot

    def failing_read(self, uri):
        if "/.firecube/claims/" in uri.to_str():
            raise PermissionError("injected claim read failure")
        return real_read(self, uri)

    with hold_exclusive_maintenance(holder, GATED, MAINT):
        with monkeypatch.context() as patched:
            patched.setattr(FsspecFilesystem, "read_snapshot", failing_read)
            with pytest.raises(ProductUnderMaintenanceError) as refused:
                _start(writer, "writer")
        assert (refused.value.owner_id, refused.value.stale) == (None, None)
        assert [c.domain for c in writer.held_claims(product=GATED)] == [_exclusive()]
    assert _run_events(tmp_path, "writer") == {"writer": ["run_started", "run_failed"]}
    assert writer.unfinished_runs(product=GATED).runs == ()


@pytest.mark.contract
def test_exclusive_acquire_fails_closed_on_a_run_listing_error(pair, tmp_path, monkeypatch):
    acquirer, writer = pair
    run = MaintenanceRun(acquirer, product=GATED, op=MAINTENANCE_OP_SCRUB, run_id=MAINT)
    run.admit()  # nothing blocks yet: the listing fails under the claim, as a late writer would
    _start(writer, "live-writer")
    real_ls = FsspecFilesystem.ls

    def failing_ls(self, uri, *a, **k):
        if uri.to_str().rstrip("/").endswith("/runs"):
            raise OSError("injected listing failure")
        return real_ls(self, uri, *a, **k)

    monkeypatch.setattr(FsspecFilesystem, "ls", failing_ls)
    with pytest.raises((ExclusiveMaintenanceRefusedError, OSError)), run.claimed():
        pass
    assert _claim_records(tmp_path / GATED) == []


@pytest.mark.contract
def test_exclusive_acquire_refuses_a_run_started_between_acquire_and_verify(
    pair, tmp_path, monkeypatch
):
    acquirer, writer = pair
    late: list[str] = []

    def writer_start_lands(_self, *_a, domain, **_k):
        if domain.identifier == _exclusive() and not late:
            late.append("late-writer")
            writer.repo.record_run_started(
                product=GATED, run_id="late-writer", output_path="", output_format="zarr",
                size=0, meta={},
            )  # fmt: skip

    _wrap(monkeypatch, ChunkManager, "acquire_claim", after=writer_start_lands)
    with (
        pytest.raises(ExclusiveMaintenanceRefusedError) as refused,
        hold_exclusive_maintenance(acquirer, GATED, MAINT),
    ):
        pass
    assert refused.value.runs == ("late-writer",)
    assert _claim_records(tmp_path / GATED) == []


@pytest.mark.contract
def test_the_holders_own_run_start_passes_the_gate(pair):
    acquirer, _ = pair
    with hold_exclusive_maintenance(acquirer, GATED, MAINT):
        _start(acquirer, MAINT)
        assert [(r.run_id, r.status) for r in acquirer.list_runs(product=GATED)] == [
            (MAINT, "started")
        ]


def _cli_args(command: str, tmp_path: Path) -> list[str]:
    root = tmp_path / GATED
    config = tmp_path / "config.toml"
    config.write_text("", encoding="utf-8")
    (tmp_path / "input").mkdir(exist_ok=True)
    common = ["--target", root.as_uri(), "--product-name", GATED, "--storage-type", "local"]
    common += ["--storage-driver", "fsspec", "--write-mode", "direct"]
    if command == "ingest":
        return ["--config-file", str(config), "ingest", "cli_test_plugin", *common, "--input-data",
                (tmp_path / "input").as_uri(), "--option", "allow_empty_source=true"]  # fmt: skip
    return ["zarr", "preallocate", "direct_zarr_capable_test_plugin", *common]


@pytest.mark.contract
@pytest.mark.parametrize("command", ["ingest", "preallocate"])
def test_cli_writer_under_exclusive_maintenance_exits_1_with_one_failed_run(
    pair, tmp_path, monkeypatch, command
):
    from cli_test_plugin import CliTestIngestor
    from direct_zarr_capable_test_plugin import DirectZarrCapableTestIngestor

    plugins = {
        "cli_test_plugin": CliTestIngestor,
        "direct_zarr_capable_test_plugin": DirectZarrCapableTestIngestor,
    }
    monkeypatch.setattr(ingestor_loader, "AVAILABLE_INGESTORS", plugins)
    monkeypatch.setattr(ingestor_loader, "_LOADED", True)
    with hold_exclusive_maintenance(pair[0], GATED, MAINT):
        result = CliRunner().invoke(cli, _cli_args(command, tmp_path), env=_local_env(tmp_path))
    assert result.exit_code == 1, result.output
    assert f"under exclusive maintenance by {MAINT}" in result.output
    assert list(_run_events(tmp_path).values()) == [["run_started", "run_failed"]]
    assert pair[1].unfinished_runs(product=GATED).runs == ()


@pytest.mark.contract
def test_restore_refused_by_a_held_exclusive_claim_records_no_run_and_keeps_that_claim(
    pair, tmp_path
):
    source, archive = tmp_path / "src.zarr", tmp_path / "a.zip"
    zarr.open_group(str(source), mode="w").create_array("a", data=np.arange(6.0))
    with zipfile.ZipFile(archive, "w") as zf:
        for p in filter(Path.is_file, source.rglob("*")):
            zf.write(p, p.relative_to(source).as_posix())
    # The restore holds the exclusive claim itself, so it is refused where it takes it.
    held = pair[1].acquire_claim(
        product=GATED, domain=exclusive_maintenance_domain(GATED), owner_id=MAINT
    )
    try:
        with (
            pytest.raises((ProductUnderMaintenanceError, ArchiveClaimError)),
            _open(tmp_path, GATED) as product,
        ):
            restore_archive(
                product,
                archive=archive.as_uri(),
                archive_path=str(archive),
                archive_format="zip",
            )
        assert _run_events(tmp_path, "archive-restore-") == {}
        assert [r for r in pair[0].list_runs(product=GATED) if "archive-restore-" in r.run_id] == []
        assert [c.domain for c in pair[1].held_claims(product=GATED)] == [_exclusive()]
    finally:
        held.release()


@pytest.mark.contract
def test_refused_index_rebuild_leaves_no_run_record_and_releases_the_index_claim(pair, tmp_path):
    class Plugin:
        time_dim_name = "time"

        def index_spec(self, ctx):
            return IndexSpec(name="gate_spec", groups={"data": IntegerAxis(slot_count=3)})

    with hold_exclusive_maintenance(pair[1], GATED, MAINT):
        with pytest.raises(ProductUnderMaintenanceError), _open(tmp_path, GATED) as product:
            rebuild_index_record(product, Plugin(), plugin_name="gate-plugin")
        assert [c.domain for c in pair[1].held_claims(product=GATED)] == [_exclusive()]
    assert pair[0].list_runs(product=GATED) == []
    assert not (tmp_path / GATED / ".firecube" / "index" / "current.json").exists()


@pytest.mark.contract
@pytest.mark.parametrize("operation", ["create", "delete"])
def test_archive_create_and_delete_refuse_when_the_claim_appears_before_their_acquire(
    tmp_path, monkeypatch, operation
):
    holder, manager = _claiming_manager(tmp_path, "s.zarr"), _claiming_manager(tmp_path, "s.zarr")
    (tmp_path / "s.zarr" / ".firecube").mkdir(parents=True)
    (tmp_path / "s.zarr" / ".firecube" / "schema.json").write_text("{}")
    (tmp_path / "s.zarr" / "zarr.json").write_text('{"zarr_format": 3, "node_type": "group"}')
    held: list[Any] = []

    def appears(_self, *_a, **_k):
        if not held:
            held.append(None)
            held[0] = holder.acquire_claim(
                product="s.zarr", domain=exclusive_maintenance_domain("s.zarr"), owner_id=MAINT
            )

    _wrap(monkeypatch, ManifestRepository, "acquire_claim", before=appears)
    out = tmp_path / "out.zip"
    try:
        if operation == "create":
            with pytest.raises(ArchiveClaimError), _open(tmp_path, "s.zarr") as product:
                create_archive(
                    product, archive=out.as_uri(), archive_path=str(out), archive_format="zip"
                )
        else:
            plan = DeletionPlan([_sample_chunk("s.zarr")], 1, {"s.zarr"}, set())
            with pytest.raises(ManifestError):
                manager.execute_deletion(plan, delete_storage=True, delete_manifest=False)
        assert held and [c.domain for c in holder.held_claims(product="s.zarr")] == [
            exclusive_maintenance_domain("s.zarr").identifier
        ]
        assert not out.exists()
    finally:
        if held:
            held[0].release()
        holder.close()
        manager.close()


@pytest.mark.contract
@pytest.mark.parametrize("case", ["absent", "own", "other"])
def test_require_exclusive_maintenance_passes_only_for_the_holder_of_the_claim(pair, case):
    holder, checker = pair
    owner = "stranger" if case == "other" else MAINT
    with nullcontext() if case == "absent" else hold_exclusive_maintenance(holder, GATED, MAINT):
        with nullcontext() if case == "own" else pytest.raises(ProductUnderMaintenanceError):
            checker.require_exclusive_maintenance(product=GATED, owner_id=owner)
        if case == "absent":  # the ordinary writers' check still passes without a claim
            checker.check_exclusive_maintenance(product=GATED, owner_id=owner)
        assert len(checker.held_claims(product=GATED)) == (case != "absent")  # reads only


@pytest.mark.contract
@pytest.mark.parametrize("start", ["run_started", "run_started_with_replacement"])
def test_stale_exclusive_claim_still_refuses_writers_and_names_clear_claim(pair, tmp_path, start):
    holder, writer = pair
    _start(holder, MAINT)
    if start == "run_started_with_replacement":
        _start(writer, "writer")
    claim = holder.acquire_claim(
        product=GATED, domain=exclusive_maintenance_domain(GATED), owner_id=MAINT
    )
    try:
        (claim_file,) = _claim_records(tmp_path / GATED)
        payload = json.loads(claim_file.read_text())
        claim_file.write_text(json.dumps({**payload, "last_heartbeat_at": 1.0}))
        with pytest.raises(ProductUnderMaintenanceError) as refused:
            if start == "run_started":
                _start(writer, "writer")
            else:
                writer.record_run_started_with_replacement(
                    product=GATED, run_id="writer", replaces=[]
                )
        assert (refused.value.owner_id, refused.value.stale) == (MAINT, True)
        text = render(refused.value)
        assert "firecube chunks claims clear" in text and "firecube chunks runs abandon" in text
        record = json.loads((tmp_path / GATED / ".firecube/runs/writer/run.json").read_text())
        assert record["status"] == "failed"
        listed = {r.run_id: r.status for r in writer.list_runs(product=GATED)}
        assert "writer" not in listed, listed  # no ledger number and no attempt marker
    finally:
        claim.release()


def _preallocate_integer(monkeypatch, tmp_path: Path, name: str) -> list[str]:
    """Register the integer-axis fixture and a mixed bounded/unbounded subclass; return the args."""
    from index_spec_integer_test_plugin import IntegerAxisIngestor

    class MixedUnbounded(IntegerAxisIngestor):
        PRODUCT_NAME: ClassVar[str] = "mixed_unbounded_test"

        def index_spec(self, ctx):
            unbounded = RegularTimeAxis(
                coordinate="timestamp", epoch="2024-01-01T00:00:00Z", cadence_s=600, mode="exact"
            )
            return IndexSpec(
                name="mixed_unbounded",
                groups={"data": IntegerAxis(slot_count=144), "unbounded": unbounded},
            )

    plugins = {"index_spec_integer_test": IntegerAxisIngestor, "mixed_unbounded": MixedUnbounded}
    monkeypatch.setattr(ingestor_loader, "AVAILABLE_INGESTORS", plugins)
    monkeypatch.setattr(ingestor_loader, "_LOADED", True)
    args = _cli_args("preallocate", tmp_path)
    args[2] = name
    return args


@pytest.mark.contract
@pytest.mark.parametrize("name", ["index_spec_integer_test", "mixed_unbounded"])
def test_preallocate_without_coordinate_arrays_is_refused_before_writing_under_maintenance(
    pair, tmp_path, monkeypatch, name
):
    args = _preallocate_integer(monkeypatch, tmp_path, name)
    with hold_exclusive_maintenance(pair[0], GATED, MAINT):
        result = CliRunner().invoke(cli, args, env=_local_env(tmp_path))
    assert result.exit_code == 1, result.output
    assert f"under exclusive maintenance by {MAINT}" in result.output
    assert not (tmp_path / GATED / "data" / "values" / "zarr.json").exists()
    assert list(_run_events(tmp_path).values()) == [["run_started", "run_failed"]]


@pytest.mark.contract
def test_exclusive_acquire_is_refused_while_a_coordinate_free_preallocate_runs(
    pair, tmp_path, monkeypatch
):
    args = _preallocate_integer(monkeypatch, tmp_path, "index_spec_integer_test")
    attempts: list[object] = []

    def acquirer_arrives(_self, *_a, run_id="", **_k):
        if run_id.startswith("preallocate") and not attempts:
            try:
                with hold_exclusive_maintenance(pair[1], GATED, MAINT) as handle:
                    attempts.append(handle)
            except ExclusiveMaintenanceRefusedError as refused:
                attempts.append(refused)

    _wrap(monkeypatch, ManifestRepository, "record_run_started", after=acquirer_arrives)
    result = CliRunner().invoke(cli, args, env=_local_env(tmp_path))
    assert result.exit_code == 0, result.output
    assert [type(a) for a in attempts] == [ExclusiveMaintenanceRefusedError]


@pytest.mark.contract
@pytest.mark.parametrize("index_claim_held", [True, False], ids=["loser-branch", "no-index-claim"])
def test_cli_index_rebuild_under_exclusive_maintenance_exits_1_and_leaves_the_root_alone(
    pair, tmp_path, monkeypatch, index_claim_held
):
    from index_spec_integer_test_plugin import IntegerAxisIngestor

    monkeypatch.setattr(
        ingestor_loader, "AVAILABLE_INGESTORS", {"index_spec_integer_test": IntegerAxisIngestor}
    )
    monkeypatch.setattr(ingestor_loader, "_LOADED", True)
    root = tmp_path / GATED
    args = ["zarr", "index", "rebuild", "--target", root.as_uri(), "--product-name", GATED]
    args += ["--plugin", "index_spec_integer_test"]
    if index_claim_held:  # the record exists and the root lacks its mirror, so a rewrite shows
        assert CliRunner().invoke(cli, args, env=_local_env(tmp_path)).exit_code == 0
        document = json.loads((root / "zarr.json").read_text())
        document["attributes"] = {}
        (root / "zarr.json").write_text(json.dumps(document))
    before = (root / "zarr.json").read_bytes() if index_claim_held else None
    with ExitStack() as stack:
        stack.enter_context(hold_exclusive_maintenance(pair[1], GATED, MAINT))
        if index_claim_held:
            domain = WriteDomain(product=GATED, category="resolved_index", name="current")
            index_claim = pair[1].acquire_claim(product=GATED, domain=domain, owner_id=MAINT)
            stack.callback(index_claim.release)
        result = CliRunner().invoke(cli, args, env=_local_env(tmp_path))
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), "expected a rendered refusal, not a traceback"
    assert f"under exclusive maintenance by {MAINT}" in result.output
    after = (root / "zarr.json").read_bytes() if (root / "zarr.json").exists() else None
    assert after == before


def _create_zip(tmp_path: Path, name: str, out: Path, **kw):
    with _open(tmp_path, name) as product:
        return create_archive(
            product, archive=out.as_uri(), archive_path=str(out), archive_format="zip", **kw
        )


def _holder_product(tmp_path: Path, op: str):
    root, out = tmp_path / "s.zarr", tmp_path / "out.zip"
    zarr.open_group(str(root), mode="w").create_group("F024").create_array("FWI", data=np.arange(8.0).reshape(2, 2, 2), chunks=(1, 2, 2), dimension_names=("timestamp", "lat", "lon"))  # fmt: skip
    (root / ".firecube").mkdir(exist_ok=True)
    (root / ".firecube" / "schema.json").write_text("{}")
    chunk = root / "F024/FWI/c/0/0/0"
    manager, cover = _claiming_manager(tmp_path, "s.zarr", fs=True), SpanCoverage("F024", ["F024/FWI"], [[0, 0]], True)  # fmt: skip
    manager.record_span(product="s.zarr", run_id="ing", batch_id="b", group="F024", status="active", coverage=cover, meta={})  # fmt: skip
    manager.repo._writer("s.zarr", "ing", resume_existing=True).append(EVENT_RECORD_UPSERT, {"type": "chunk", "key": "F024/FWI/c/0/0/0", "size": 1, "timestamp": 1.0, "schema_version": SCHEMA_VERSION}, meta={}, flush=True)  # fmt: skip  # legacy chunk record: the facade has no producer
    manager.record_run_terminal(product="s.zarr", run_id="ing", output_path="", output_format="zarr", size=0, meta={}, status="complete")  # fmt: skip
    records = lambda: [c.key for c in manager.list_spans(product="s.zarr", chunk_type="chunk")]  # noqa: E731
    spans = lambda: manager.list_spans(product="s.zarr", chunk_type="span")  # noqa: E731
    calls = {
        "create": lambda **kw: _create_zip(tmp_path, "s.zarr", out, **kw),
        "delete_chunks": lambda **kw: manager.execute_deletion(DeletionPlan([_sample_chunk("s.zarr")], 1, {"s.zarr"}, set()), **kw),
        "delete_spans": lambda **kw: manager.delete_spans(spans(), **kw),
    }  # fmt: skip
    archived = lambda: out.exists() and zipfile.ZipFile(out).read("F024/FWI/c/0/0/0") == chunk.read_bytes()  # fmt: skip  # noqa: E731
    done = {"create": archived, "delete_chunks": lambda: not chunk.exists() and records() == [], "delete_spans": lambda: spans() == () and not chunk.exists()}  # fmt: skip
    return calls[op], done[op], lambda: chunk.exists() and records() == ["F024/FWI/c/0/0/0"]


@pytest.mark.parametrize("op", ["create", "delete_chunks", "delete_spans"])
@pytest.mark.parametrize("case", ["holder", "other-holder-id", "no-claim", "writer-beside", "writer-owned-by-holder", "lost-after-acquire", "interrupt-after-acquire"])  # fmt: skip
def test_holder_run_id_admits_only_the_owner_of_a_lone_exclusive_claim(tmp_path, monkeypatch, op, case):  # fmt: skip
    call, done, intact = _holder_product(tmp_path, op)
    holder, claims, stack = _claiming_manager(tmp_path, "s.zarr"), [], ExitStack()
    if case != "no-claim":
        claims.append(stack.enter_context(hold_exclusive_maintenance(holder, "s.zarr", MAINT)))
    if case in ("writer-beside", "writer-owned-by-holder"):
        claims.append(holder.acquire_claim(product="s.zarr", domain=_claim_domain("s.zarr"), owner_id="w" if case == "writer-beside" else MAINT))  # fmt: skip
    listed = lambda: sorted((c.domain, c.owner_id) for c in holder.held_claims(product="s.zarr"))  # noqa: E731
    root = tmp_path / "s.zarr"
    tree = lambda: {p: p.read_bytes() for p in root.rglob("*") if p.is_file() and "claims" not in p.parts}  # fmt: skip  # noqa: E731
    expected, before = listed(), tree()
    real, released, raised, interrupt = ManifestRepository.acquire_claim, [], None, KeyboardInterrupt("maintenance claim read")  # fmt: skip
    if case.endswith("-after-acquire"):  # once the operation holds its own claim, the exclusive one goes or its read is interrupted  # fmt: skip
        real_release, expected = type(claims[0]).release, [] if case.startswith("lost") else expected  # fmt: skip
        monkeypatch.setattr(type(claims[0]), "release", lambda s: (released.append(s.info.domain), real_release(s))[1])  # fmt: skip

        def acquire(self, **kw):
            handle = real(self, **kw)
            if kw["domain"].name != "exclusive":
                if case.startswith("lost"):
                    claims[0].release()
                else:
                    monkeypatch.setattr(ManifestRepository, "read_claim_by_domain", Mock(side_effect=interrupt))  # fmt: skip
            return handle

        monkeypatch.setattr(ManifestRepository, "acquire_claim", acquire)
    try:
        if case == "holder":
            call(holder_run_id=MAINT)
        else:
            with pytest.raises((ArchiveClaimError, ManifestError, KeyboardInterrupt), match=r"(?i)maintenance|holder|claim") as raised:  # fmt: skip
                call(holder_run_id="other" if case == "other-holder-id" else MAINT)
        held = listed()
    finally:
        for claim in claims:
            claim.release()
        stack.close()
    lines = [json.loads(n) for f in sorted((root / ".firecube" / "runs").glob("*/events-*.jsonl")) for n in f.read_text().splitlines() if n]  # fmt: skip
    named = [e["event_type"] for e in lines if e.get("record", {}).get("meta", {}).get("holder_run_id") == MAINT]  # fmt: skip
    ok, recorded = case == "holder", [EVENT_MAINTENANCE_STARTED, EVENT_MAINTENANCE_COMPLETED]
    assert (done(), held, named) == (ok, expected, recorded if ok else [])
    assert ok or (tree() == before and intact()), "a refused call changed the product"
    assert case != "interrupt-after-acquire" or (raised is not None and raised.value is interrupt and len([d for d in released if d != claims[0].info.domain]) == 1)  # fmt: skip


@pytest.mark.contract
@pytest.mark.parametrize("owner", [None, "someone-else"], ids=["no-claim", "foreign-claim"])
def test_holder_run_id_on_a_plain_store_is_refused_and_writes_nothing(tmp_path, owner):
    root, out = tmp_path / "plain.zarr", tmp_path / "out.zip"
    zarr.open_group(str(root), mode="w").create_array("a", data=np.arange(3.0))
    tree = lambda: {p: p.read_bytes() for p in root.rglob("*") if p.is_file() and "claims" not in p.parts}  # fmt: skip  # noqa: E731
    create = lambda **kw: _create_zip(tmp_path, "plain.zarr", out, **kw)  # noqa: E731
    manager = _claiming_manager(tmp_path, "plain.zarr")
    stack = ExitStack()
    if owner:
        stack.enter_context(hold_exclusive_maintenance(manager, "plain.zarr", owner))
    before = tree()  # taken after the acquire, which stamps .firecube/product.json
    try:
        with pytest.raises(ArchiveClaimError):
            create(holder_run_id=MAINT)
        assert not out.exists() and tree() == before
    finally:
        stack.close()
        manager.close()
    assert create().run_id is None and out.exists()


def _label_managers(tmp_path: Path) -> tuple[ChunkManager, ChunkManager]:
    """Two managers over one store URI that differ only in the product label."""
    base = make_test_binding(tmp_path, product="cube.zarr")
    uri = StorageUri.from_local_path(tmp_path / "cube.zarr")
    managers = []
    for label in ("alpha", "beta"):
        identity = ProductIdentity.from_uri(uri, "zarr", product_name=label)
        workspace = tmp_path / f"ws-{label}"
        workspace.mkdir()
        managers.append(
            ChunkManager(binding=dataclasses.replace(base, identity=identity), workspace=workspace)
        )
    return managers[0], managers[1]


def _start_beta(beta: ChunkManager) -> None:
    beta.record_run_started(
        product="beta", run_id="rb", output_path="", output_format="zarr", size=0, meta={}
    )


def _assert_beta_left_nothing(tmp_path: Path, beta: ChunkManager, claims_before: list[str]) -> None:
    assert not (tmp_path / "cube.zarr" / ".firecube" / "runs" / "rb" / "run.json").exists()
    assert [c.domain for c in beta.held_claims(product="beta")] == claims_before


def test_second_label_is_refused_while_exclusive_claim_is_held(tmp_path: Path) -> None:
    alpha, beta = _label_managers(tmp_path)
    try:
        with hold_exclusive_maintenance(alpha, "alpha", MAINT):
            before = [c.domain for c in alpha.held_claims(product="alpha")]
            with pytest.raises(FirecubeError):
                beta.check_exclusive_maintenance(product="beta", owner_id="w")
            with pytest.raises(FirecubeError):
                _start_beta(beta)
            _assert_beta_left_nothing(tmp_path, beta, before)
    finally:
        alpha.close()
        beta.close()


def test_run_under_a_second_label_is_refused(tmp_path: Path) -> None:
    alpha, beta = _label_managers(tmp_path)
    try:
        alpha.record_run_started(
            product="alpha", run_id="ra", output_path="", output_format="zarr", size=0, meta={}
        )
        with pytest.raises(FirecubeError):
            _start_beta(beta)
        _assert_beta_left_nothing(tmp_path, beta, [])
    finally:
        alpha.close()
        beta.close()


_ADMISSION_DRIVERS = {
    "fsspec": (FsspecFilesystem, FsspecAtomicWriter),
    "obstore": (ObstoreFilesystem, ObstoreAtomicWriter),
}
_REGION = WriteDomain(product=GATED, category="zarr_region", name="F024:slot=1")


def _admit(manager: ChunkManager) -> None:
    MaintenanceRun(manager, product=GATED, op=MAINTENANCE_OP_SCRUB, run_id=MAINT).admit()


@pytest.mark.parametrize("driver", sorted(_ADMISSION_DRIVERS))
def test_admission_makes_the_same_driver_calls_at_any_claim_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver: str
) -> None:
    """The admission makes the same driver calls with 10 as with 100 released region claims."""
    # A run record rewrite and a claim renewal follow the wall clock, not the claim history:
    # no heartbeat may fire in the counted window. The count keeps to this test's own directory.
    monkeypatch.setitem(
        cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__), "heartbeat_threshold_s", 1e9
    )
    monkeypatch.setitem(
        cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__),
        "heartbeat_interval_s",
        10**9,
    )
    log = count_driver_requests(monkeypatch, *_ADMISSION_DRIVERS[driver], root=tmp_path)
    calls: dict[int, int] = {}
    for released in (10, 100):
        root = tmp_path / str(released)
        root.mkdir()
        binding = make_test_binding(root, product=GATED, driver=driver)  # type: ignore[arg-type]
        manager = ChunkManager(binding=binding, workspace=root)
        try:
            with manager.acquire_claim(product=GATED, domain=_REGION, owner_id="stamp"):
                pass  # the first claim records the product label
        finally:
            manager.close()
        # A driver without compare-delete leaves a released record behind; write those records.
        for index in range(released):
            domain = WriteDomain(GATED, "zarr_region", f"F024:slot={index}")
            (root / GATED / ".firecube" / "claims" / domain.claim_name).write_text(
                json.dumps(
                    {
                        "domain": domain.identifier,
                        "owner_id": f"released-{index}",
                        "acquired_at": 1.0,
                        "last_heartbeat_at": 2.0,
                        "state": "released",
                        "revision": f"r{index}",
                    }
                )
            )
        assert len(_claim_records(root / GATED)) == released
        manager = ChunkManager(binding=binding, workspace=root)
        try:
            log.clear()
            _admit(manager)
            calls[released] = sum(log.values())
        finally:
            manager.close()
    assert calls[100] == calls[10], calls


def _hold_live_attempt(manager: ChunkManager, run_id: str):
    """Start `run_id` and hold a region claim for it, as an ingest attempt that is alive does."""
    _start(manager, run_id)
    return manager.acquire_claim(product=GATED, domain=_REGION, owner_id=run_id)


def _attempt_markers(tmp_path: Path, run_id: str) -> list[dict[str, Any]]:
    markers = (tmp_path / GATED / ".firecube" / "attempts").glob(f"{run_id}~*.json")
    return [json.loads(path.read_text()) for path in markers]


def test_admission_abandoned_live_refuses_while_the_attempt_holds_a_claim(pair, tmp_path):
    """An attempt abandoned while it is alive keeps its tombstoned marker, and the admission refuses."""
    attempt, operator = pair
    held = _hold_live_attempt(attempt, "live-attempt")
    try:
        operator.abandon_run(product=GATED, run_id="live-attempt", reason="operator")
        with pytest.raises(ExclusiveMaintenanceRefusedError):
            _admit(operator)
        assert [bool(marker["tomb"]) for marker in _attempt_markers(tmp_path, "live-attempt")] == [
            True
        ]
    finally:
        held.release()


def test_admission_stale_run_live_claim_keeps_the_marker_of_a_live_attempt(pair, tmp_path):
    """A stale run.json beside a fresh marker and claim refuses the admission and survives the sweep."""
    attempt, operator = pair
    held = _hold_live_attempt(attempt, "live-attempt")
    try:
        age_run(tmp_path / GATED / ".firecube" / "runs" / "live-attempt", 7200)
        with pytest.raises(ExclusiveMaintenanceRefusedError):
            _admit(operator)

        swept = operator.abandon_stale_runs(product=GATED, reason="sweep", dry_run=False)

        assert (swept.abandoned, swept.skipped_fresh) == ([], ["live-attempt"])
        assert len(_attempt_markers(tmp_path, "live-attempt")) == 1
        with pytest.raises(ExclusiveMaintenanceRefusedError):
            _admit(operator)
    finally:
        held.release()


@pytest.mark.parametrize(
    "category,name",
    [
        ("maintenance", "archive_create"),
        ("fresh_output", "product"),
        ("zarr_region", "F024:slot=1"),
    ],
    ids=[
        "live_archive_create_claim",
        "live_fresh_output_claim",
        "held_region_claim_of_a_marked_run",
    ],
)
def test_admission_refuses_while_another_owner_holds_a_live_claim(pair, category, name):
    """A live claim of another owner refuses the admission and the refusal names its owner."""
    holder, operator = pair
    if category == "zarr_region":
        _start(holder, "holder")  # a region claim is held by a run that has a marker
    with (
        holder.acquire_claim(
            product=GATED, domain=WriteDomain(GATED, category, name), owner_id="holder"
        ),
        pytest.raises(ExclusiveMaintenanceRefusedError) as refused,
    ):
        _admit(operator)
    assert "holder" in str(refused.value)


def test_admission_marker_beside_a_complete_run_still_refuses(pair, tmp_path):
    """A marker left beside a complete run.json refuses: any marker present is a refusal."""
    attempt, operator = pair
    _start(attempt, "done-run")
    marker = next((tmp_path / GATED / ".firecube" / "attempts").glob("done-run~*.json"))
    saved = marker.read_bytes()
    attempt.record_run_terminal(
        product=GATED, run_id="done-run", output_path="", output_format="zarr", size=0,
        meta={}, status="complete",
    )  # fmt: skip
    assert not marker.exists()
    marker.write_bytes(saved)

    with pytest.raises(ExclusiveMaintenanceRefusedError, match="done-run"):
        _admit(operator)


def test_errors_library_text_names_the_python_abandon_and_the_cli_command(pair):
    """The library door shows the public call and the CLI command, never an internal class."""
    attempt, operator = pair
    _start(attempt, "stuck")

    with pytest.raises(ExclusiveMaintenanceRefusedError) as refused:
        _admit(operator)

    text = str(refused.value)
    assert "p.chunks.runs.abandon" in text, text
    assert "firecube chunks runs abandon" in text, text
    assert "ChunkManager" not in text, text


@pytest.mark.parametrize(
    "case", ["abandoned", "tombstoned", "live", "damaged", "tombstoned_damaged"]
)
def test_admission_refusal_names_the_sweep_for_a_tombstone_else_the_abandon(pair, tmp_path, case):
    """An abandon leaves the marker and only the sweep removes it; other runs name their abandon."""
    attempt, operator = pair
    _start(attempt, "stuck")
    if case == "abandoned":
        operator.abandon_run(product=GATED, run_id="stuck", reason="operator")
    if case.startswith("tombstoned"):  # the marker tombstoned while run.json still says started
        marker = next((tmp_path / GATED / ".firecube" / "attempts").glob("stuck~*.json"))
        marker.write_text(json.dumps({**json.loads(marker.read_text()), "tomb": True}))
    if case.endswith("damaged"):
        (tmp_path / GATED / ".firecube" / "runs" / "stuck" / "run.json").write_text("{not json")

    with pytest.raises(ExclusiveMaintenanceRefusedError) as refused:
        _admit(operator)

    text, swept = render(refused.value), case in ("abandoned", "tombstoned")
    assert ("--all-stale" in text) is swept, text
    assert ("--run-id stuck" in text) is not swept, text


@pytest.mark.parametrize("group", ["/", "F024"])
def test_admission_refuses_an_append_claim_on_a_stored_group_without_a_marker(
    pair, tmp_path, group
):
    """The admission reads `zarr_append` per stored group, the root and a created group alike."""
    holder, operator = pair
    zarr.open_group(str(tmp_path / GATED), mode="a").require_group("F024")
    claim = holder.acquire_claim(
        product=GATED, domain=_claim_domain(GATED, group), owner_id="holder"
    )
    try:
        with pytest.raises(ExclusiveMaintenanceRefusedError, match="holder"):
            _admit(operator)
    finally:
        claim.release()


@pytest.mark.parametrize("case", ["live", "tombstoned"])
def test_delete_is_refused_by_an_attempt_marker_that_holds_no_claim(pair, tmp_path, case):
    """A delete refuses on a marker alone; a tombstone names the sweep, a live marker the abandon."""
    attempt, operator = pair
    _start(attempt, "marked")
    if case == "tombstoned":
        marker = next((tmp_path / GATED / ".firecube" / "attempts").glob("marked~*.json"))
        marker.write_text(json.dumps({**json.loads(marker.read_text()), "tomb": True}))
    assert not _claim_records(tmp_path / GATED)

    with pytest.raises(ManifestError) as refused:
        operator.delete_spans([_sample_span(GATED)], dry_run=False)

    text = render(refused.value)
    assert "marked" in text
    assert ("--all-stale" in text) is (case == "tombstoned"), text
    assert ("--run-id marked" in text) is (case == "live"), text


def test_run_refuses_an_op_whose_claim_the_admission_does_not_read(pair):
    """A per-operation claim missing from ADMISSION_CLAIM_DOMAINS would be a conflict nobody reads."""
    with pytest.raises(ValueError, match="no_such_op"):
        MaintenanceRun(pair[0], product=GATED, op="no_such_op", run_id="r", exclusive=False)
