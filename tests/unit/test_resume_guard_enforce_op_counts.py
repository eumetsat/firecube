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

import logging
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import SpanCoverage
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.storage.uri import StorageUri
from firecube.ingestor.errors import ResumeConflictError
from firecube.ingestor.runtime.resume_guard import ResumeGuard
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import (
    CountingFilesystem,
    RequestLog,
    admission_requests,
    count_driver_requests,
    make_counting_local_fs,
)

PRODUCT = "product.zarr"
PLUGIN = "op-count-plugin"
DIRECT_PLUGIN = "direct_zarr_capable_test_plugin"


class PathCountingFilesystem(CountingFilesystem):
    """CountingFilesystem variant that records which paths were listed."""

    def __init__(self, fs: Any) -> None:
        super().__init__(fs)
        self.ls_paths: list[str] = []

    def ls(self, uri: StorageUri, detail: bool = False, refresh: bool = False) -> list[Any]:
        self.ls_paths.append(uri.path)
        return super().ls(uri, detail=detail, refresh=refresh)


def _make_ctx(**options: Any) -> MagicMock:
    ctx = MagicMock()
    ctx.force_reingest = bool(options.pop("force_reingest", False))
    ctx.option.side_effect = lambda name, default=None: options.get(name, default)
    return ctx


def _make_manager(tmp_path: Path) -> tuple[ChunkManager, PathCountingFilesystem]:
    _counting_fs, real_fs = make_counting_local_fs(tmp_path)
    counting_fs = PathCountingFilesystem(real_fs)
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, product=PRODUCT),
        workspace=tmp_path,
        filesystem=counting_fs,
    )
    return manager, counting_fs


def _make_guard(manager: ChunkManager) -> ResumeGuard:
    return ResumeGuard(
        plugin_name=PLUGIN,
        chunk_manager=manager,
        log=logging.getLogger(__name__),
        slice_meta_keys=(),
    )


def _seed_completed_runs(manager: ChunkManager, *, count: int = 10) -> None:
    for index in range(count):
        run_id = f"run-{index:02d}"
        meta = {"plugin": PLUGIN, "sequence": index}
        manager.record_run_started(
            product=PRODUCT,
            run_id=run_id,
            output_path=f"file:///tmp/{run_id}",
            output_format="zarr",
            size=1,
            meta=meta,
        )
        if index == 0:
            manager.record_span(
                PRODUCT,
                run_id,
                "batch-0",
                "group-a",
                "active",
                coverage=SpanCoverage(
                    group="group-a",
                    arrays=["data"],
                    time_index_ranges=[[0, 9]],
                ),
                meta={"plugin": PLUGIN},
            )
        manager.record_run_terminal(
            product=PRODUCT,
            run_id=run_id,
            output_path=f"file:///tmp/{run_id}",
            output_format="zarr",
            size=1,
            meta=meta,
            status="complete",
        )


def _runs_ls_count(counting_fs: PathCountingFilesystem) -> int:
    return sum(1 for path in counting_fs.ls_paths if path.endswith("/.firecube/runs"))


@pytest.mark.unit
def test_enforce_lists_runs_directory_once_across_scan_passes(tmp_path: Path) -> None:
    manager, counting_fs = _make_manager(tmp_path)
    _seed_completed_runs(manager)
    counting_fs.reset()
    counting_fs.ls_paths.clear()

    _make_guard(manager).enforce(
        ctx=_make_ctx(),
        product=PRODUCT,
        slot_range=(10, 20),
        slot_group="group-a",
    )

    assert _runs_ls_count(counting_fs) == 1


@pytest.mark.unit
def test_cache_restores_on_exception(tmp_path: Path) -> None:
    manager, _counting_fs = _make_manager(tmp_path)
    guard = _make_guard(manager)
    manager.record_run_started(
        product=PRODUCT,
        run_id="active-run",
        output_path="file:///tmp/active-run",
        output_format="zarr",
        size=1,
        meta={"plugin": PLUGIN},
    )

    with manager.repo.run_entries_cache_scope():
        outer_cache = manager.repo._run_entries_cache

        with pytest.raises(ResumeConflictError, match="Non-terminal run"):
            guard.enforce(ctx=_make_ctx(), product=PRODUCT)

        assert manager.repo._run_entries_cache is outer_cache

    assert manager.repo._run_entries_cache is None


@pytest.mark.unit
def test_nested_enforce_scope_restores_outer_cache(tmp_path: Path) -> None:
    manager, _counting_fs = _make_manager(tmp_path)
    guard = _make_guard(manager)

    with manager.repo.run_entries_cache_scope():
        outer_cache = manager.repo._run_entries_cache

        guard.enforce(ctx=_make_ctx(), product=PRODUCT)

        assert manager.repo._run_entries_cache is outer_cache

    assert manager.repo._run_entries_cache is None


# Storage requests of the CLI, by driver method, counted on the fsspec driver and its atomic
# writer. Characterisation of commit 36b4e660: the constants below are what that commit makes,
# and they must stay equal while the run-record rule is refactored. Produced by running
#   uv run pytest tests/unit/test_resume_guard_enforce_op_counts.py -k request_counts
# at 36b4e660 with the dictionaries emptied; the failure message prints the measured counts.
# The count grows with the number of prior runs because the history scan has no index yet.
APPEND_INGEST_REQUESTS = {
    10: {
        "compare_delete": 101,
        "create_if_absent": 101,
        "exists": 166,
        "ls": 37,
        "makedirs": 103,
        "open": 37,
        "read_bytes": 160,
        "read_snapshot": 2,
        "replace_atomic": 4,
    },
    100: {
        "compare_delete": 101,
        "create_if_absent": 101,
        "exists": 256,
        "ls": 217,
        "makedirs": 103,
        "open": 307,
        "read_bytes": 160,
        "read_snapshot": 2,
        "replace_atomic": 4,
    },
}
RUNS_LIST_REQUESTS = {
    10: {"exists": 13, "ls": 12, "open": 11, "read_bytes": 1},
    100: {"exists": 103, "ls": 102, "open": 101, "read_bytes": 1},
}


@pytest.fixture
def driver_requests(monkeypatch: pytest.MonkeyPatch) -> RequestLog:
    """Count every call of the fsspec driver and its atomic writer made while the fixture lives."""
    return count_driver_requests(monkeypatch, FsspecFilesystem, FsspecAtomicWriter)


def _cube_with_prior_runs(
    tmp_path: Path, prior_runs: int, driver: str = "fsspec"
) -> tuple[Path, list[str]]:
    """Preallocate a cube with the fixture plugin and record ``prior_runs`` completed runs."""
    cube = tmp_path / "cube.zarr"
    flags = [
        *["--target", cube.as_uri(), "--product-name", "p"],
        *["--storage-type", "local", "--storage-driver", driver, "--write-mode", "direct"],
    ]
    preallocated = CliRunner().invoke(cli, ["zarr", "preallocate", DIRECT_PLUGIN, *flags])
    assert preallocated.exit_code == 0, preallocated.output
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, product=cube.name, label="p"), workspace=tmp_path
    )
    try:
        for index in range(prior_runs):
            record = {
                "product": "p",
                "run_id": f"prior-{index:04d}",
                "output_path": "file:///tmp/prior",
                "output_format": "zarr",
                "size": 1,
                "meta": {"plugin": DIRECT_PLUGIN},
            }
            manager.record_run_started(**record)
            manager.record_run_terminal(**record, status="complete")
    finally:
        manager.close()
    return cube, flags


@pytest.mark.unit
@pytest.mark.parametrize("prior_runs", sorted(APPEND_INGEST_REQUESTS))
def test_append_ingest_requests_stay_within_recorded_baseline(
    tmp_path: Path, driver_requests: RequestLog, prior_runs: int
) -> None:
    """An append ingest makes at most the storage requests it made at 36b4e660 (equal at base)."""
    _, flags = _cube_with_prior_runs(tmp_path, prior_runs)
    driver_requests.clear()

    ingested = CliRunner().invoke(
        cli,
        [
            *["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp"],
            *["--option", "no_progress=true", *flags, "--slot-start", "0", "--slot-end", "100"],
        ],
    )

    assert ingested.exit_code == 0, ingested.output
    assert sum(driver_requests.values()) <= sum(APPEND_INGEST_REQUESTS[prior_runs].values()), dict(
        driver_requests
    )


@pytest.mark.unit
@pytest.mark.slow
@pytest.mark.parametrize("driver", ["fsspec", "obstore"])
def test_unfinished_run_question_costs_the_same_at_any_history_size(
    tmp_path: Path, driver: str
) -> None:
    """The admission that asks "is any run unfinished?" reads no more run.json at 1000 runs than at 10."""
    per_run = r"/\.firecube/(runs/[^/]+/run\.json|active(/.*)?)$"
    cost: dict[int, int] = {}
    for prior_runs in (10, 100, 1000):
        (tmp_path / str(prior_runs)).mkdir()
        cube, _ = _cube_with_prior_runs(tmp_path / str(prior_runs), prior_runs, driver)
        cost[prior_runs] = admission_requests(cube, "p", driver).touching(per_run)
    assert len(set(cost.values())) == 1, cost


@pytest.mark.unit
@pytest.mark.parametrize("prior_runs", sorted(RUNS_LIST_REQUESTS))
def test_runs_list_requests_stay_within_recorded_baseline(
    tmp_path: Path, driver_requests: RequestLog, prior_runs: int
) -> None:
    """``chunks runs list`` makes at most its 36b4e660 requests and lists no run directory."""
    cube, _ = _cube_with_prior_runs(tmp_path, prior_runs)
    driver_requests.clear()

    listed = CliRunner().invoke(cli, ["chunks", "runs", "list", "--target", cube.as_uri()])

    assert listed.exit_code == 0, listed.output
    assert sum(driver_requests.values()) <= sum(RUNS_LIST_REQUESTS[prior_runs].values())
    assert driver_requests.touching(r"/\.firecube/runs/[^/]+$", "ls") == 0
