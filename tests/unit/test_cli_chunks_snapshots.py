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
import shutil
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager
from firecube.core.storage.uri import StorageUri
from tests.helpers.chunks import bound
from tests.helpers.storage import make_test_binding


class _FakeSnapshotsManager:
    def __init__(self) -> None:
        self.rebuilt: list[str] = []
        self.heads_read: list[str] = []

    def ledger_head(self, product: str) -> int:
        self.heads_read.append(product)
        return 0

    def write_checkpoint(self, product: str):
        self.rebuilt.append(product)
        return {
            "product": product,
            "checkpoint": 0,
            "head": 0,
            "written": False,
            "manifest": None,
            "repaired": [],
        }


def test_rebuild_help_advertises_dry_run_only():
    r = CliRunner().invoke(cli, ["chunks", "compact", "rebuild", "--help"])

    assert r.exit_code == 0
    assert "--dry-run" in r.output
    assert "--yes-i-really-mean-it" not in r.output


def test_rebuild_dry_run_does_not_invoke_manager(monkeypatch):
    manager = _FakeSnapshotsManager()
    monkeypatch.setattr(
        "firecube.cli.chunks._compact.target_product",
        lambda *args, **kwargs: bound(manager),
    )

    r = CliRunner().invoke(
        cli,
        [
            "chunks",
            "compact",
            "rebuild",
            "--target",
            "file:///tmp/wk/TEST_PRODUCT.zarr",
            "--dry-run",
        ],
    )

    assert r.exit_code == 0, r.output
    assert "[dry-run]" in r.output
    assert manager.rebuilt == []
    assert manager.heads_read == ["TEST_PRODUCT.zarr"]


def test_rebuild_without_dry_run_does_not_require_confirmation(monkeypatch):
    manager = _FakeSnapshotsManager()
    monkeypatch.setattr(
        "firecube.cli.chunks._compact.target_product",
        lambda *args, **kwargs: bound(manager),
    )

    r = CliRunner().invoke(
        cli,
        [
            "chunks",
            "compact",
            "rebuild",
            "--target",
            "file:///tmp/wk/TEST_PRODUCT.zarr",
        ],
    )

    assert r.exit_code == 0, r.output
    assert "yes-i-really-mean-it" not in r.output.lower()
    assert manager.rebuilt == ["TEST_PRODUCT.zarr"]


@pytest.mark.contract
@pytest.mark.parametrize("group", ["compact", "snapshots"])
def test_compact_checkpoint_rebuild_writes_one_at_the_ledger_head_and_status_reports_it(
    group, tmp_path
):
    uri = _product_with_a_completed_span(tmp_path, runs=13)  # 13 is no multiple of the interval 10
    control = tmp_path / "P.zarr" / ".firecube"
    base = ["chunks", group]
    opts = ["--target", uri, "--workspace", str(tmp_path / "ws"), "-f", "json"]

    rebuilt = CliRunner().invoke(cli, [*base, "rebuild", *opts])
    status = CliRunner().invoke(cli, [*base, "status", *opts])

    assert rebuilt.exit_code == 0 and status.exit_code == 0, (rebuilt.output, status.output)
    hint = control / "checkpoint" / "_hint.json"
    assert hint.is_file(), "rebuild wrote no checkpoint/_hint.json"
    head = max(int(path.stem) for path in control.glob("ledger/*/*.json"))
    assert (head, json.loads(hint.read_text())["N"]) == (13, 13)
    assert not (control / "compact").exists(), "rebuild wrote a key under .firecube/compact/"
    status_json = json.loads(status.output)
    assert status_json["exists"] is True
    assert 13 in [v for v in status_json.values() if v is not True], status_json


@pytest.mark.contract
def test_compact_rebuild_on_a_store_of_the_old_layout_upgrades_it_and_changes_nothing_else(
    tmp_path,
):
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "stores" / "branch-211eca35"
    store = tmp_path / "store.zarr"
    shutil.copytree(fixture, store)
    control = store / ".firecube"
    for unfinished in ("run-started", "run-damaged"):  # a rebuild is refused while one exists
        shutil.rmtree(control / "runs" / unfinished)
    shutil.rmtree(control / "active")  # the marker files of those two runs and the store mark

    def tree() -> dict[Path, bytes]:
        # The local driver leaves a permanent guard file beside every conditional write.
        return {
            p: p.read_bytes()
            for p in store.rglob("*")
            if p.is_file() and p.name != ".firecube-claims.lock"
        }

    before = tree()

    rebuilt = _compact(StorageUri.from_local_path(store).to_str(), tmp_path, "rebuild")

    assert rebuilt.exit_code == 0, rebuilt.output
    schema = json.loads((control / "schema.json").read_text())
    assert (schema["schema_version"], schema["layout"]) == ("v3", "ledger-v1")
    after = tree()
    changed = {
        p.relative_to(store).parts[:2] for p in {*before, *after} if before.get(p) != after.get(p)
    }
    documented = {
        (".firecube", "schema.json"),  # replaced last by the upgrade
        (".firecube", "compact"),  # removed once the checkpoint exists
        (".firecube", "ledger"),
        (".firecube", "checkpoint"),
        (".firecube", "runs"),  # only the fence run directory, checked below
    }
    assert changed <= documented, changed - documented
    old_runs = {p: b for p, b in before.items() if "runs" in p.relative_to(store).parts[:2]}
    assert old_runs and all(after[p] == b for p, b in old_runs.items()), "an old run was rewritten"
    hint = json.loads((control / "checkpoint" / "_hint.json").read_text())
    head = max(int(p.stem) for p in control.glob("ledger/*/*.json"))
    assert hint["N"] == head == 4, "the upgrade numbers three old runs and its fence run"


@pytest.mark.contract
def test_compact_status_reports_the_tail_after_the_checkpoint(tmp_path):
    uri = _product_with_a_completed_span(tmp_path, runs=13)
    assert _compact(uri, tmp_path, "rebuild").exit_code == 0
    manager = ChunkManager(binding=make_test_binding(tmp_path, product="P.zarr"))
    for n in (14, 15):  # below the 2K tail that makes a writer checkpoint on its own
        run: dict[str, Any] = {"product": "P.zarr", "run_id": f"r{n}", "output_path": "", "size": 0}
        manager.record_run_started(**run, output_format="zarr", meta={})
        manager.record_span("P.zarr", f"r{n}", "b1", "G", "active", meta={"group": "G"})
        manager.record_run_terminal(**run, output_format="zarr", meta={}, status="complete")
    manager.close()

    status = _compact(uri, tmp_path, "status")

    assert status.exit_code == 0, status.output
    reported = json.loads(status.output)
    assert (reported["checkpoint"], reported["head"], reported["tail"]) == (13, 15, 2), reported


@pytest.mark.contract
def test_snapshots_alias_is_hidden_from_chunks_help():
    listed = CliRunner().invoke(cli, ["chunks", "--help"]).output

    assert "compact" in listed and "snapshots" not in listed


def _product_with_a_completed_span(tmp_path: Path, runs: int = 1) -> str:
    manager = ChunkManager(binding=make_test_binding(tmp_path, product="P.zarr"))
    for n in range(1, runs + 1):
        run: dict[str, Any] = {"product": "P.zarr", "run_id": f"r{n}", "output_path": "", "size": 0}
        manager.record_run_started(**run, output_format="zarr", meta={})
        manager.record_span("P.zarr", f"r{n}", "b1", "G", "active", meta={"group": "G"})
        manager.record_run_terminal(**run, output_format="zarr", meta={}, status="complete")
    manager.close()
    return StorageUri.from_local_path(tmp_path / "P.zarr").to_str()


def _compact(uri: str, tmp_path: Path, verb: str):
    opts = ["--target", uri, "--workspace", str(tmp_path / "ws"), "-f", "json"]
    return CliRunner().invoke(cli, ["chunks", "compact", verb, *opts])


@pytest.mark.contract
@pytest.mark.parametrize("damage", ["missing", "not-json"])
def test_compact_status_refuses_a_checkpoint_whose_manifest_is_unreadable(tmp_path, damage):
    uri = _product_with_a_completed_span(tmp_path)
    _compact(uri, tmp_path, "rebuild")
    manifests = list((tmp_path / "P.zarr" / ".firecube" / "checkpoint").glob("manifests/*/*.json"))
    assert len(manifests) == 1, "rebuild wrote no checkpoint manifest"
    meta = manifests[0]
    if damage == "missing":
        meta.unlink()
    else:
        meta.write_text("not json", encoding="utf-8")

    status = _compact(uri, tmp_path, "status")

    assert status.exit_code == 1, status.output
    assert isinstance(status.exception, SystemExit), "expected a rendered refusal, not a traceback"
    assert str(meta) in status.output
