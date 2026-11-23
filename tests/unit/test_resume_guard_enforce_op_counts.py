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
import re
import shutil
import uuid
from collections import Counter
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock

import boto3
import pytest
from click.testing import CliRunner
from direct_zarr_capable_test_plugin import DirectZarrCapableTestIngestor
from s3fs import S3FileSystem

from firecube.cli.main import cli
from firecube.core.controlplane.claims import FilesystemClaimService
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import SpanCoverage
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.filesystem.obstore_backend import ObstoreAtomicWriter, ObstoreFilesystem
from firecube.core.storage.uri import StorageUri
from firecube.ingestor.errors import ResumeConflictError
from firecube.ingestor.runtime.resume_guard import ResumeGuard
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import (
    CountingFilesystem,
    CountingMotoServer,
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


def _cube_flags(cube: Path, driver: str) -> list[str]:
    return [
        *["--target", cube.as_uri(), "--product-name", "p"],
        *["--storage-type", "local", "--storage-driver", driver, "--write-mode", "direct"],
    ]


def _cube_with_prior_runs(
    tmp_path: Path, prior_runs: int, driver: str = "fsspec"
) -> tuple[Path, list[str]]:
    """Preallocate a cube with the fixture plugin and record ``prior_runs`` completed runs."""
    cube = tmp_path / "cube.zarr"
    flags = _cube_flags(cube, driver)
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


SLOPE_PER_PRIOR_RUN = {"fsspec": 4.0, "obstore": 6.0}
SLOPE_TOLERANCE = 0.5
LISTINGS_PER_PRIOR_RUN = {"fsspec": 1}
QUESTION_REQUESTS = r"/\.firecube/(runs/[^/]+/run\.json|active(/.*)?)$"
RUNS_KEYS = r"\.firecube/runs(/|$)"


def _append_costs(
    monkeypatch: pytest.MonkeyPatch, driver: str, sizes: tuple[int, int]
) -> dict[int, dict[str, int]]:
    """Requests of one append ingest and of the unfinished-run question at each history size.

    The history is real ingests into one S3 store on a counting moto server. After the first
    measurement the same store grows to the second size, so a size is the number of prior runs.
    """
    endpoint_env = {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_S3_ADDRESSING_STYLE": "path",
        "FIRECUBE_ACCESS_KEY": "testing",
        "FIRECUBE_SECRET_KEY": "testing",
        "FIRECUBE_REGION": "us-east-1",
        "FIRECUBE_PATH_STYLE": "true",
    }
    real_schema = DirectZarrCapableTestIngestor.zarr_schema

    def one_slot_chunks(self: Any, ctx: Any) -> Any:
        return [
            replace(
                group,
                arrays=[
                    replace(a, chunks=(1, 10)) if a.name == "data" else a for a in group.arrays
                ],
            )
            for group in real_schema(self, ctx)
        ]

    monkeypatch.setattr(DirectZarrCapableTestIngestor, "zarr_schema", one_slot_chunks)
    costs: dict[int, dict[str, int]] = {}
    bucket = f"append-cost-{uuid.uuid4().hex[:12]}"
    with CountingMotoServer() as server:
        for name, value in {**endpoint_env, "FIRECUBE_ENDPOINT_URL": server.endpoint}.items():
            monkeypatch.setenv(name, value)
        boto3.client("s3", endpoint_url=server.endpoint, region_name="us-east-1").create_bucket(
            Bucket=bucket
        )
        flags = [
            *["--target", f"s3://{bucket}/cube.zarr", "--product-name", "p"],
            *["--storage-type", "s3", "--storage-driver", driver, "--write-mode", "direct"],
        ]

        def ingest(slot: int) -> None:
            S3FileSystem.clear_instance_cache()
            argv = ["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp", *flags]
            argv += [
                "--option",
                "no_progress=true",
                "--slot-start",
                str(slot),
                "--slot-end",
                str(slot + 1),
            ]
            result = CliRunner().invoke(cli, argv)
            assert result.exit_code == 0, result.output

        prepared = CliRunner().invoke(cli, ["zarr", "preallocate", DIRECT_PLUGIN, *flags])
        assert prepared.exit_code == 0, prepared.output
        slot = 0
        for size in sizes:
            while slot < size:
                ingest(slot)
                slot += 1
            server.clear()
            ingest(slot)
            slot += 1
            costs[size] = {
                "total": len(server.requests),
                "runs_heads": server.count(RUNS_KEYS, "HeadObject"),
                "runs_listings": server.count(RUNS_KEYS, "ListObjectsV2", "ListObjects"),
            }
            S3FileSystem.clear_instance_cache()
            manager = ChunkManager(
                binding=server.binding(bucket, "cube.zarr", driver=driver),
                workspace=Path("."),
            )
            server.clear()
            manager.unfinished_runs(product="p")
            manager.close()
            costs[size]["question"] = server.count(QUESTION_REQUESTS)
    return costs


def _assert_append_cost_is_flat_per_prior_run(
    monkeypatch: pytest.MonkeyPatch, driver: str, low: int, high: int
) -> None:
    costs = _append_costs(monkeypatch, driver, (low, high))
    gap = high - low
    slope = (costs[high]["total"] - costs[low]["total"]) / gap
    heads = costs[high]["runs_heads"] - costs[low]["runs_heads"]
    listings = costs[high]["runs_listings"] - costs[low]["runs_listings"]

    assert slope <= SLOPE_PER_PRIOR_RUN[driver] + SLOPE_TOLERANCE, (slope, costs)
    assert heads <= 0, (heads, costs)
    assert listings <= LISTINGS_PER_PRIOR_RUN.get(driver, listings) * gap, (listings, costs)
    assert costs[low]["question"] == costs[high]["question"], costs


@pytest.mark.unit
@pytest.mark.slow
def test_symptom_p1_fsspec_append_cost_per_prior_run_stays_at_the_recorded_slope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On S3 with fsspec one append costs at most 4.0 requests more per prior run, no run HEAD."""
    _assert_append_cost_is_flat_per_prior_run(monkeypatch, "fsspec", 5, 15)


@pytest.mark.unit
@pytest.mark.slow
def test_symptom_p2_obstore_append_cost_per_prior_run_stays_at_the_recorded_slope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On S3 with obstore one append costs at most 6.0 requests more per prior run, no run HEAD."""
    _assert_append_cost_is_flat_per_prior_run(monkeypatch, "obstore", 5, 15)


@pytest.mark.unit
def test_symptom_p3_fsspec_append_cost_per_prior_run_is_checked_in_the_default_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The per-run cost of p1 on fsspec with 2 and 4 prior runs, so the default CI lane sees it."""
    _assert_append_cost_is_flat_per_prior_run(monkeypatch, "fsspec", 2, 4)


DRIVER_CLASSES = {
    "fsspec": (FsspecFilesystem, FsspecAtomicWriter),
    "obstore": (ObstoreFilesystem, ObstoreAtomicWriter),
}
HISTORY_SIZES = (10, 1000)
PRIOR_RUN_READS = re.compile(r"/\.firecube/runs/prior-\d+/")
SLICE_WITH_TIME_BOUNDS = {"time_min": "2024-01-01T00:00:00", "time_max": "2024-01-02T00:00:00"}


@pytest.fixture(scope="module")
def prior_run_cube(
    tmp_path_factory: pytest.TempPathFactory,
) -> Callable[[str, int, Path], tuple[Path, list[str]]]:
    """Copy a cube with N prior runs into a directory; each history is built once per module."""
    built: dict[tuple[str, int], Path] = {}

    def copy_into(driver: str, prior_runs: int, into: Path) -> tuple[Path, list[str]]:
        if (driver, prior_runs) not in built:
            root = tmp_path_factory.mktemp(f"{driver}-{prior_runs}")
            built[driver, prior_runs] = _cube_with_prior_runs(root, prior_runs, driver)[0]
        cube = into / "cube.zarr"
        shutil.copytree(built[driver, prior_runs], cube)
        return cube, _cube_flags(cube, driver)

    return copy_into


def _most_reads_of_one_prior_run_file(log: RequestLog) -> int:
    reads = Counter(
        path
        for name, path in log.paths
        if name in ("open", "read_bytes", "read_snapshot") and PRIOR_RUN_READS.search(path)
    )
    return max(reads.values(), default=0)


@pytest.mark.unit
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_symptom_p23_e1_p23fix_a1_resume_append_makes_the_same_driver_calls_at_any_history_size(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    prior_run_cube: Callable[[str, int, Path], tuple[Path, list[str]]],
    driver: str,
) -> None:
    """A DirectZarr append that only proceeds makes no more driver calls and lists no more names at 1000 prior runs than at 10."""
    # Two writes follow the wall clock, not the history: the run record is rewritten on an append
    # once 30 s have passed since its last write, and a held claim is renewed every 30 s. A run
    # that a loaded machine stretches past 30 s makes those calls at one size and not at the
    # other, so no renewal may fire here. Every other call is still counted.
    # The count also keeps to this test's own directory. The driver patch sees every thread of the
    # worker process, and a claim that an earlier test left held keeps a heartbeat thread that
    # renews it against that test's store every 30 s. Those calls are on another store, not part
    # of the cost of this append, and they land in one size's window and not the other's.
    writer_defaults = cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__)
    claim_defaults = cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__)
    monkeypatch.setitem(writer_defaults, "heartbeat_threshold_s", 1e9)
    monkeypatch.setitem(claim_defaults, "heartbeat_interval_s", 10**9)
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver], root=tmp_path)
    calls: dict[int, int] = {}
    listed_names: dict[int, int] = {}
    for prior_runs in HISTORY_SIZES:
        (tmp_path / str(prior_runs)).mkdir()
        _, flags = prior_run_cube(driver, prior_runs, tmp_path / str(prior_runs))
        log.clear()
        argv = ["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp", *flags]
        ingested = CliRunner().invoke(
            cli, [*argv, "--option", "no_progress=true", "--option", "resume_existing=true"]
        )
        assert ingested.exit_code == 0, ingested.output
        calls[prior_runs] = sum(log.values())
        listed_names[prior_runs] = sum(len(names) for _, names in log.listed)
    assert calls[max(HISTORY_SIZES)] == calls[min(HISTORY_SIZES)], calls
    assert listed_names[max(HISTORY_SIZES)] == listed_names[min(HISTORY_SIZES)], listed_names


@pytest.mark.unit
@pytest.mark.parametrize("prior_runs", HISTORY_SIZES)
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_symptom_p23_p1c_p23fix_a1_guard_with_time_bounds_reads_each_prior_run_record_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    prior_run_cube: Callable[[str, int, Path], tuple[Path, list[str]]],
    driver: str,
    prior_runs: int,
) -> None:
    """With time bounds in the slice meta the guard reads no prior run's record more than once."""
    cube, _ = prior_run_cube(driver, prior_runs, tmp_path)
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver])
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, product=cube.name, label="p", driver=driver),  # type: ignore[arg-type]
        workspace=tmp_path,
    )
    try:
        guard = ResumeGuard(
            plugin_name=DIRECT_PLUGIN,
            chunk_manager=manager,
            log=logging.getLogger(__name__),
            slice_meta_keys=(),
        )
        log.clear()
        guard.enforce(ctx=_make_ctx(), product="p", slice_meta=SLICE_WITH_TIME_BOUNDS)
    finally:
        manager.close()

    assert _most_reads_of_one_prior_run_file(log) <= 1, dict(log)


@pytest.mark.unit
@pytest.mark.parametrize("prior_runs", HISTORY_SIZES)
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_symptom_p23_p3a_p23fix_a1_force_reingest_reads_each_prior_run_record_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    prior_run_cube: Callable[[str, int, Path], tuple[Path, list[str]]],
    driver: str,
    prior_runs: int,
) -> None:
    """A force_reingest append with no slice keys reads no prior run's record more than once."""
    _, flags = prior_run_cube(driver, prior_runs, tmp_path)
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver])
    argv = ["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp", *flags]

    ingested = CliRunner().invoke(
        cli, [*argv, "--option", "no_progress=true", "--option", "force_reingest=true"]
    )

    assert ingested.exit_code == 0, ingested.output
    assert _most_reads_of_one_prior_run_file(log) <= 1, dict(log)
