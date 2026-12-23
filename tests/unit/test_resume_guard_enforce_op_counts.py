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

import gzip
import itertools
import json
import logging
import re
import shutil
import time
import uuid
from collections import Counter
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any, NamedTuple, cast
from unittest.mock import MagicMock, patch

import boto3
import numpy as np
import pytest
import xarray as xr
import zarr
from click.testing import CliRunner
from direct_zarr_capable_test_plugin import DirectZarrCapableTestIngestor
from s3fs import S3FileSystem

from firecube.cli.main import cli
from firecube.core.controlplane._checkpoint import bucket_of
from firecube.core.controlplane._ledger import LedgerRunWriter
from firecube.core.controlplane.claims import FilesystemClaimService
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import RunAlreadyTerminalError, SpanCoverage, WriteDomain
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

    # The ledger layout answers from the attempt markers and the ledger: runs/ is listed no time
    # (the old layout listed it once, by a full scan), so no scan pass lists it again.
    assert _runs_ls_count(counting_fs) == 0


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
def driver_requests(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> RequestLog:
    """Count the fsspec driver calls on the test's own directory while the fixture lives.

    The driver patch sees every thread of the worker process, and a claim that an earlier test
    left held keeps a heartbeat thread that renews it against that test's store. Those calls are
    on another store, so the count keeps to ``tmp_path``. No run-record rewrite and no claim
    renewal may fire inside the window either: both follow the wall clock, not the history.
    """
    writer_defaults = cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__)
    claim_defaults = cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__)
    monkeypatch.setitem(writer_defaults, "heartbeat_threshold_s", 1e9)
    monkeypatch.setitem(claim_defaults, "heartbeat_interval_s", 10**9)
    return count_driver_requests(monkeypatch, FsspecFilesystem, FsspecAtomicWriter, root=tmp_path)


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
    """An append ingest makes at most the storage requests it made at 36b4e660, plus one per claim taken."""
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
    # A claim taken by an attempt reads that attempt's marker once: at most one more request
    # per claim than at 36b4e660. The claims taken follow the slot range, never the history.
    claims_taken = driver_requests.touching(r"/\.firecube/claims/", "create_if_absent")
    ceiling = sum(APPEND_INGEST_REQUESTS[prior_runs].values()) + claims_taken
    assert sum(driver_requests.values()) <= ceiling, (claims_taken, dict(driver_requests))


# One ranged ingest start on a preallocated cube with no prior run and no peer, by driver method,
# on the fsspec driver. The start of 1d0216f1 is the first dictionary: no admission claim and one
# resume-guard pass. The other two are what a start adds to it: the run admission claim (its
# create and its release together take one each of the five methods listed) and the second
# resume-guard pass (the first pass's `ls` and `read_bytes` reads of the control plane again,
# with no `validate_zarr` inspection). No claim is retried, so no retry read is added.
START_BEFORE_ADMISSION = {
    "compare_delete": 102,
    "compare_replace": 3,
    "create_if_absent": 106,
    "exists": 150,
    "ls": 20,
    "makedirs": 103,
    "open": 2,
    "read_bytes": 169,
    "read_snapshot": 106,
}
ADMISSION_CLAIM = {
    "compare_delete": 1,
    "create_if_absent": 1,
    "exists": 1,
    "makedirs": 1,
    "read_bytes": 1,
}
SECOND_GUARD_PASS = {"ls": 5, "read_bytes": 5}


@pytest.mark.unit
def test_one_ranged_ingest_start_makes_the_stated_requests(
    tmp_path: Path, driver_requests: RequestLog
) -> None:
    """A ranged ingest with no peer makes its earlier requests, the admission claim's two and the second guard pass."""
    _, flags = _cube_with_prior_runs(tmp_path, 0)
    driver_requests.clear()

    ingested = CliRunner().invoke(
        cli,
        [
            *["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp"],
            *["--option", "no_progress=true", *flags, "--slot-start", "0", "--slot-end", "100"],
        ],
    )

    assert ingested.exit_code == 0, ingested.output
    stated = Counter(START_BEFORE_ADMISSION) + Counter(ADMISSION_CLAIM) + Counter(SECOND_GUARD_PASS)
    assert dict(driver_requests) == dict(stated), dict(driver_requests)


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


SLOPE_PER_PRIOR_RUN = {"fsspec": 6.0, "obstore": 6.0}
SLOPE_TOLERANCE = 0.5
LISTINGS_PER_PRIOR_RUN = {"fsspec": 1}
QUESTION_REQUESTS = r"/\.firecube/(runs/[^/]+/run\.json|active(/.*)?)$"
RUNS_KEYS = r"\.firecube/runs(/|$)"


S3_ENV = {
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


def _append_costs(
    monkeypatch: pytest.MonkeyPatch, driver: str, sizes: tuple[int, int]
) -> dict[int, dict[str, int]]:
    """Requests of one append ingest and of the unfinished-run question at each history size.

    The history is real ingests into one S3 store on a counting moto server. After the first
    measurement the same store grows to the second size, so a size is the number of prior runs.
    """
    endpoint_env = S3_ENV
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
def test_fsspec_append_cost_per_prior_run_stays_at_the_recorded_slope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On S3 with fsspec one append costs at most 6.0 requests more per prior run, no run HEAD."""
    _assert_append_cost_is_flat_per_prior_run(monkeypatch, "fsspec", 5, 15)


@pytest.mark.unit
@pytest.mark.slow
def test_obstore_append_cost_per_prior_run_stays_at_the_recorded_slope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On S3 with obstore one append costs at most 6.0 requests more per prior run, no run HEAD."""
    _assert_append_cost_is_flat_per_prior_run(monkeypatch, "obstore", 5, 15)


GENERIC_ZARR_APPEND_REQUESTS = {
    "fsspec": 240,
    "obstore": 180,
}  # measured on 01c798b0


@pytest.mark.unit
@pytest.mark.parametrize("driver", sorted(GENERIC_ZARR_APPEND_REQUESTS))
def test_generic_zarr_resume_append_requests_stay_within_recorded_baseline(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, driver: str
) -> None:
    """A GenericZarr append of three days onto three, with resume_existing, on S3 makes at most the recorded requests."""
    # Neither a run-record rewrite nor a claim renewal may fire inside the window: both follow the clock.
    monkeypatch.setitem(
        cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__), "heartbeat_threshold_s", 1e9
    )
    monkeypatch.setitem(
        cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__),
        "heartbeat_interval_s",
        10**9,
    )
    for name, days in (("first", range(1, 4)), ("second", range(4, 7))):
        (tmp_path / name).mkdir()
        for day in days:
            values = np.full((1, 10, 10), float(day), dtype="float32")
            coords = {"time": [np.datetime64(f"2024-01-{day:02d}", "ns")]}
            coords |= {"lat": np.arange(10.0), "lon": np.arange(10.0)}
            xr.Dataset(
                {"precipitation": (("time", "lat", "lon"), values)}, coords=coords
            ).to_netcdf(tmp_path / name / f"day{day}.nc", engine="h5netcdf")
    bucket = f"generic-append-{uuid.uuid4().hex[:12]}"
    with CountingMotoServer() as server:
        for name, value in {**S3_ENV, "FIRECUBE_ENDPOINT_URL": server.endpoint}.items():
            monkeypatch.setenv(name, value)
        boto3.client("s3", endpoint_url=server.endpoint, region_name="us-east-1").create_bucket(
            Bucket=bucket
        )

        def ingest(name: str, *options: str) -> None:
            S3FileSystem.clear_instance_cache()
            argv = ["ingest", "precip_daily", "--input-data", (tmp_path / name).as_uri()]
            argv += ["--target", f"s3://{bucket}/cube.zarr", "--product-name", "p"]
            argv += ["--storage-type", "s3", "--storage-driver", driver, "--write-mode", "direct"]
            result = CliRunner().invoke(cli, [*argv, "--option", "no_progress=true", *options])
            assert result.exit_code == 0, result.output

        ingest("first")
        server.clear()
        ingest("second", "--option", "resume_existing=true")
        requests = len(server.requests)
        chunks_written = server.count(r"cube\.zarr/default/precipitation/c/", "PutObject")
    assert chunks_written >= 1, "the append wrote no chunk of the data variable"
    assert requests <= GENERIC_ZARR_APPEND_REQUESTS[driver], Counter(
        op for op, _ in server.requests
    )


GROUP_LISTINGS_BEFORE_FIRST_WRITE = {
    "fsspec": 7,
    "obstore": 3,
}  # measured on 7e6dfe32, three runs each


@pytest.mark.unit
@pytest.mark.parametrize("driver", sorted(GROUP_LISTINGS_BEFORE_FIRST_WRITE))
def test_resumed_first_write_of_an_absent_group_costs_one_listing_of_the_group(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, driver: str
) -> None:
    """Before the first write of a group a resume lists the group once more than before, to find a key under it."""
    for name, value in S3_ENV.items():
        monkeypatch.setenv(name, value)
    for day in range(1, 4):
        values = np.full((1, 10, 10), float(day), dtype="float32")
        coords = {"time": [np.datetime64(f"2024-01-{day:02d}", "ns")]}
        coords |= {"lat": np.arange(10.0), "lon": np.arange(10.0)}
        xr.Dataset({"precipitation": (("time", "lat", "lon"), values)}, coords=coords).to_netcdf(
            tmp_path / f"day{day}.nc", engine="h5netcdf"
        )
    bucket = f"absent-group-{uuid.uuid4().hex[:12]}"
    with CountingMotoServer() as server:
        monkeypatch.setenv("FIRECUBE_ENDPOINT_URL", server.endpoint)
        boto3.client("s3", endpoint_url=server.endpoint, region_name="us-east-1").create_bucket(
            Bucket=bucket
        )
        S3FileSystem.clear_instance_cache()
        driver_calls = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver])
        argv = ["ingest", "precip_daily", "--input-data", tmp_path.as_uri()]
        argv += ["--target", f"s3://{bucket}/cube.zarr", "--product-name", "p"]
        argv += ["--storage-type", "s3", "--storage-driver", driver, "--write-mode", "direct"]
        argv += ["--option", "no_progress=true", "--option", "resume_existing=true"]

        result = CliRunner().invoke(cli, argv)

        assert result.exit_code == 0, result.output
        requests = list(server.requests)
    first_write = next(
        i
        for i, (op, keys) in enumerate(requests)
        if op == "PutObject" and keys[0].startswith("cube.zarr/default/")
    )
    listings = [
        keys[0]
        for op, keys in requests[:first_write]
        if op.startswith("ListObjects") and re.match(r"cube\.zarr/default(/|$)", keys[0])
    ]
    # One driver find is two requests on fsspec (s3fs lists, then lists again after a failed HEAD) and one on obstore.
    increment = {"fsspec": 2, "obstore": 1}[driver]
    assert len(listings) == GROUP_LISTINGS_BEFORE_FIRST_WRITE[driver] + increment, (
        first_write,
        listings,
    )
    assert driver_calls.touching(r"cube\.zarr/default/?$", "find") == 1, "group find calls"


@pytest.mark.unit
def test_fsspec_append_cost_per_prior_run_is_checked_in_the_default_lane(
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
def test_resume_append_makes_the_same_driver_calls_at_any_history_size(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ledger_histories: Callable[[str, int | str, int], Path],
    driver: str,
) -> None:
    """A DirectZarr append that only proceeds makes no more driver calls and lists no more names at 2010 prior runs than at 1010.

    The two ledger heads sit at the same offset of shard 1 and shard 2: the head shard's fill
    depends on the head modulo 1000, so a pair such as 10 and 1000 lists different name counts.
    Tagged e2: until the forward-only hint finds the head, the head is found by listing ``ledger/``,
    which names one more shard at 2010 than at 1010."""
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
    for prior_runs in PRIOR_HEADS:
        cube = _copy(ledger_histories(driver, prior_runs, 0), tmp_path / str(prior_runs))
        flags = _cube_flags(cube, driver)
        log.clear()
        argv = ["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp", *flags]
        ingested = CliRunner().invoke(
            cli, [*argv, "--option", "no_progress=true", "--option", "resume_existing=true"]
        )
        assert ingested.exit_code == 0, ingested.output
        # The seed wrote slots 0-99 and the plugin delivers slots 0-199: the resume skips the
        # written half and appends the new half, so the calls counted are those of an append.
        stored = cast("Any", zarr.open_group(store=str(cube), mode="r", zarr_format=3)["data/data"])
        assert [float(v) for v in stored[:200, 0]] == [float(slot) for slot in range(200)]
        calls[prior_runs] = sum(log.values())
        listed_names[prior_runs] = sum(len(names) for _, names in log.listed)
    assert calls[max(PRIOR_HEADS)] == calls[min(PRIOR_HEADS)], calls
    assert listed_names[max(PRIOR_HEADS)] == listed_names[min(PRIOR_HEADS)], listed_names


@pytest.mark.unit
@pytest.mark.parametrize("prior_runs", HISTORY_SIZES)
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_guard_with_time_bounds_reads_each_prior_run_record_once(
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
def test_force_reingest_reads_each_prior_run_record_once(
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


# The cost gate of the ledger. Every row runs one path on a copy of a history whose ledger head
# is 1010 and on a copy whose head is 2010: shard 1 against shard 2 of the ledger at the same offset,
# with the same checkpoint and the same tail. The calls and the listed names must be equal, and the
# calls must stay within the formula of the bounds table. The histories are built through
# record_run_started and record_run_terminal, once per driver for the whole module.
SHARD_NAMES = 1000
CHECKPOINT_EVERY = 10
PRIOR_HEADS = (1010, 2010)
TAILS = (0, 2 * CHECKPOINT_EVERY)
# A delete is a maintenance run and a delete entry: two commits (e1a, e1b). Rule 15 has a writer
# write a checkpoint when it takes a multiple of K or sees a tail longer than 2K. After a
# checkpoint at a multiple of K, a tail of 17 makes the two numbers 18 and 19 past it: neither is a
# multiple of K and the tail stays under 2K, so a delete row on it pays for no checkpoint write.
TWO_ENTRY_TAIL = 2 * CHECKPOINT_EVERY - 3
SCHEMA_READ = 1  # schema.json, read once per ChunkManager before the first question
# The first write on a v2 store: one full scan (about 4 calls per run) and one create per run, plus
# the constant calls the formula leaves out: the fence run, the checkpoint at the head, the
# schema.json reads and swap, and the removal of the old markers.
# The checkpoint the upgrade writes holds its `~runs` family in up to 256 buckets, and each bucket
# is one more PUT: min(R, 256) calls on top of the formula of the bounds table.
FULL_SCAN_PER_RUN = 4
CREATE_PER_RUN = 1
UPGRADE_FIXED_CALLS = 60
CHECKPOINT_RUNS_BUCKETS = 256

Op = Callable[[Path, str, RequestLog], None]


def _question(tail: int, shards: int, blocks: int = 0) -> int:
    """Hint, manifest, ``blocks`` blocks, the tail listing, one read per tail entry."""
    return 2 + blocks + shards + tail


def _commit(shards: int) -> int:
    """Marker compare-and-swap, head listing, create, read-back of the one entry up to the own."""
    return 1 + shards + 1 + 1


def _open_manager(cube: Path, driver: str) -> ChunkManager:
    binding = make_test_binding(cube.parent, product=cube.name, label="p", driver=driver)  # type: ignore[arg-type]
    return ChunkManager(binding=binding, workspace=cube.parent)


def _run_record(run_id: str) -> dict[str, Any]:
    return {
        "product": "p",
        "run_id": run_id,
        "output_path": "file:///tmp/prior",
        "output_format": "zarr",
        "size": 1,
        "meta": {"plugin": DIRECT_PLUGIN},
    }


def _seed_cube(root: Path, driver: str) -> Path:
    """A preallocated cube: a span with time bounds on slots 500-599, and an ingest of slots 0-100."""
    cube, flags = _cube_with_prior_runs(root, 0, driver)
    april = "2024-04-01T00:00:00"
    coverage = SpanCoverage(
        group="data",
        arrays=["data"],
        time_index_ranges=[[500, 599]],
        time_min=april,
        time_max=april,
    )
    manager = _open_manager(cube, driver)
    try:
        manager.record_run_started(**_run_record("seed-span"))
        meta = {"plugin": DIRECT_PLUGIN, "group": "data", "time_min": april, "time_max": april}
        manager.record_span(
            "p", "seed-span", "seed-batch", "data", "active", coverage=coverage, meta=meta
        )
        manager.record_run_terminal(**_run_record("seed-span"), status="complete")
    finally:
        manager.close()
    argv = ["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp", "--option", "no_progress=true"]
    ingested = CliRunner().invoke(cli, [*argv, *flags, "--slot-start", "0", "--slot-end", "100"])
    assert ingested.exit_code == 0, ingested.output
    return cube


def _head(cube: Path) -> int:
    """The ledger head; before the ledger exists, the number of recorded runs."""
    ledger = cube / ".firecube" / "ledger"
    counted = ledger.rglob("*.json") if ledger.is_dir() else (cube / ".firecube" / "runs").iterdir()
    return sum(1 for _ in counted)


def _add_runs(cube: Path, driver: str, count: int) -> None:
    first = sum(1 for _ in (cube / ".firecube" / "runs").iterdir())
    manager = _open_manager(cube, driver)
    try:
        for index in range(first, first + count):
            manager.record_run_started(**_run_record(f"prior-{index:05d}"))
            manager.record_run_terminal(**_run_record(f"prior-{index:05d}"), status="complete")
    finally:
        manager.close()


def _copy(source: Path, into: Path) -> Path:
    into.mkdir(parents=True)
    shutil.copytree(source, into / "cube.zarr")
    return into / "cube.zarr"


def _with_tail(source: Path, driver: str, tail: int, into: Path) -> Path:
    """A copy with ``tail`` more runs whose checkpoints are dropped: the newest stays source's."""
    cube = _copy(source, into)
    checkpoint = cube / ".firecube" / "checkpoint"
    if checkpoint.is_dir():
        shutil.copytree(checkpoint, into / "saved")
    _add_runs(cube, driver, tail)
    if checkpoint.is_dir():
        shutil.rmtree(checkpoint)
        shutil.copytree(into / "saved", checkpoint)
    return cube


def _build_histories(root: Path, driver: str) -> dict[tuple[int | str, int], Path]:
    """Cubes by (ledger head, tail): head 0 is the seed alone, ``"cross"`` ends at 2010 past 1990."""
    (root / "work").mkdir()
    work = _seed_cube(root / "work", driver)
    built: dict[tuple[int | str, int], Path] = {(0, 0): _copy(work, root / "empty")}
    tails = (TAILS[1], TWO_ENTRY_TAIL)
    _add_runs(work, driver, max(PRIOR_HEADS[0] - _head(work), 0))
    built[PRIOR_HEADS[0], 0] = _copy(work, root / "first")
    for tail in tails:
        built[PRIOR_HEADS[0], tail] = _with_tail(work, driver, tail, root / f"first-tail{tail}")
    _add_runs(work, driver, max(PRIOR_HEADS[1] - TAILS[1] - _head(work), 0))
    for tail in tails:
        built["cross", tail] = _with_tail(work, driver, tail, root / f"cross{tail}")
    _add_runs(work, driver, max(PRIOR_HEADS[1] - _head(work), 0))
    built[PRIOR_HEADS[1], 0] = work
    for tail in tails:
        built[PRIOR_HEADS[1], tail] = _with_tail(work, driver, tail, root / f"second-tail{tail}")
    return built


@pytest.fixture(scope="module")
def ledger_histories(
    tmp_path_factory: pytest.TempPathFactory,
) -> Callable[[str, int | str, int], Path]:
    """The cube of one driver at a ledger head and a tail length; built once per driver."""
    built: dict[str, dict[tuple[int | str, int], Path]] = {}

    def history(driver: str, head: int | str, tail: int) -> Path:
        if driver not in built:
            built[driver] = _build_histories(tmp_path_factory.mktemp(f"ledger-{driver}"), driver)
        return built[driver][head, tail]

    return history


@pytest.fixture
def pinned_heartbeats(monkeypatch: pytest.MonkeyPatch) -> None:
    """No run-record rewrite and no claim renewal fires inside a counting window.

    Both follow the wall clock, not the history: a loaded machine that stretches a row past 30 s
    would make those calls at one size and not at the other.
    """
    writer_defaults = cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__)
    claim_defaults = cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__)
    monkeypatch.setitem(writer_defaults, "heartbeat_threshold_s", 1e9)
    monkeypatch.setitem(claim_defaults, "heartbeat_interval_s", 10**9)


def _cli_op(*words: str, chunks: bool = False, exit_code: int = 0) -> Op:
    """Run ``firecube <words>`` against the cube and count only its calls."""

    def op(cube: Path, driver: str, log: RequestLog) -> None:
        argv = [*words, *_cube_flags(cube, driver)]
        env = {}
        if chunks:
            argv = ["chunks", *words, "--target", cube.as_uri()]
            env = {"FIRECUBE_STORAGE_TYPE": "local", "FIRECUBE_STORAGE_DRIVER": driver}
        log.clear()
        result = CliRunner().invoke(cli, argv, env=env)
        assert result.exit_code == exit_code, result.output
        assert "No chunks found" not in result.output, result.output

    return op


def _ingest_op(*options: str, exit_code: int = 0) -> Op:
    words = ["ingest", DIRECT_PLUGIN, "--input-data", "file:///tmp", "--option", "no_progress=true"]
    return _cli_op(*words, *options, exit_code=exit_code)


def _question_op(ask: Callable[[ChunkManager], object]) -> Op:
    def op(cube: Path, driver: str, log: RequestLog) -> None:
        manager = _open_manager(cube, driver)
        try:
            log.clear()
            ask(manager)
        finally:
            manager.close()

    return op


def _commit_op(cube: Path, driver: str, log: RequestLog) -> None:
    manager = _open_manager(cube, driver)
    try:
        manager.record_run_started(**_run_record("commit-probe"))
        log.clear()
        manager.record_run_terminal(**_run_record("commit-probe"), status="complete")
    finally:
        manager.close()


# One row per path: the op, the calls its formula adds to the same op on a store with no prior runs
# (``tail`` ledger entries after the checkpoint, ``shards`` shards the tail spans), and whether the
# formula adds to that cost. A question has no cost of its own: its formula is the whole cost.
# The history holds spans on slots 0-99 and 500-599 of the group "data". Blocks are 256 slots,
# so the spans occupy three blocks: 0 (slots 0-255), 1 (256-511) and 2 (512-767). A range query
# reads the blocks it touches: [100, 200) and [0, 100) one (block 0), the April filter two (1, 2),
# and a listing of every span of the group all three.
#
# A row is (op, calls its formula adds to the same op on a store with no prior runs, whether that
# baseline is added, how many logical tail traversals the formula allows). A traversal is one
# question or one head listing: slot_range asks one question in each of the two guard passes and
# commits (3), force_reingest asks twice and commits (3: the bounds table allows the question
# twice, with no shared listing).
# The commit row's ``s - 1`` is a delta over the baseline, not the table's absolute formula
# (1 + s + 1 + (c - seen)); e1a replaces it with the decomposition of the real terminal path.
_SLOT_RANGE = ("--slot-start", "100", "--slot-end", "200")
_FORCE_REINGEST = ("--slot-start", "0", "--slot-end", "100", "--option", "force_reingest=true")
_ZARR_SLOTS = ("zarr", "slots", DIRECT_PLUGIN, "--input-data", "file:///tmp")
_DELETE_APRIL = ("delete", "--time-range", "2024-04-01:2024-04-01", "--manifest-only")
_DELETE_OP = _cli_op(*_DELETE_APRIL, "--yes-i-really-mean-it", chunks=True)
COST_ROWS = [
    pytest.param(
        _ingest_op(*_SLOT_RANGE),
        lambda t, s: SCHEMA_READ + _question(t, s, 1) + _commit(s),
        True,
        3,
        id="cost_slot_range",
    ),
    pytest.param(
        _ingest_op(*_FORCE_REINGEST),
        lambda t, s: SCHEMA_READ + 2 * _question(t, s, 1) + _commit(s),
        True,
        3,
        id="cost_force_reingest",
    ),
    pytest.param(
        _ingest_op(exit_code=1),
        lambda t, s: SCHEMA_READ + _question(t, s),
        True,
        1,
        id="cost_refused_rerun",
    ),
    pytest.param(
        _cli_op(*_ZARR_SLOTS),
        lambda t, s: SCHEMA_READ + _question(t, s),
        True,
        1,
        id="cost_zarr_slots",
    ),
    pytest.param(
        _cli_op("list", "-f", "json", chunks=True),
        # the listing reads the span history once and finds the duplicate spans in that read
        lambda t, s: SCHEMA_READ + _question(t, s, 3),
        True,
        1,
        id="cost_chunks_list",
    ),
    pytest.param(
        _DELETE_OP,
        lambda t, s: SCHEMA_READ + _question(t, s, 2) + 2 * _commit(s),
        True,
        # one question, the commits of the maintenance run and of the delete, and two ledger
        # head lookups of the stale-plan checks
        5,
        id="cost_chunks_delete",
    ),
    pytest.param(_commit_op, lambda t, s: s - 1, True, 1, id="cost_commit"),
    *[
        pytest.param(
            _question_op(ask),
            lambda t, s, extra=extra: SCHEMA_READ + extra(t, s),
            False,
            1,
            id=f"cost_question_{name}",
        )
        for name, ask, extra in [
            ("unfinished_runs", lambda m: m.unfinished_runs(product="p"), lambda t, s: 1),
            ("stale_runs", lambda m: m.stale_runs(product="p"), lambda t, s: 1),
            ("has_runs", lambda m: m.has_runs(product="p"), lambda t, s: 2),
            ("has_active_spans", lambda m: m.has_active_spans(product="p"), _question),
            (
                "spans_overlapping",
                lambda m: m.spans_overlapping(product="p", group="data", start=100, end=200),
                lambda t, s: _question(t, s, 1),
            ),
            (
                "spans_of_run",
                lambda m: m.spans_of_run(product="p", run_id="seed-span"),
                lambda t, s: _question(t, s, 3),
            ),
            ("slot_coverage", lambda m: m.slot_coverage(product="p"), _question),
            (
                "list_spans",
                lambda m: m.list_spans(product="p"),
                lambda t, s: _question(t, s, 4),  # the three span blocks and the `~other` bucket
            ),
        ]
    ],
]


class Cost(NamedTuple):
    """What one run of a path cost: its calls, its listed names, and the ledger it met."""

    calls: int
    names: int
    tail: int | None  # ledger entries after the checkpoint; None while no ledger or hint exists
    checkpoint: int | None  # the N of the hint
    listings: list[list[str]]  # the names of each ls and find call, in order


LEDGER_ENTRY = re.compile(r"(?:^|/)ledger/(\d{8})/\d{20}\.json$")


def _checkpoint_of(cube: Path) -> tuple[int, int] | None:
    """The hint's N and the number of ledger entries; None while the ledger or the hint is absent."""
    firecube = cube / ".firecube"
    hint, ledger = firecube / "checkpoint" / "_hint.json", firecube / "ledger"
    if not (hint.is_file() and ledger.is_dir()):
        return None
    return json.loads(hint.read_text())["N"], sum(1 for _ in ledger.rglob("*.json"))


def _cost_of(op: Op, source: Path, into: Path, log: RequestLog, driver: str) -> Cost:
    """Run ``op`` on a copy of ``source`` and return what it cost."""
    cube = _copy(source, into)
    found = _checkpoint_of(cube)
    op(cube, driver, log)
    return Cost(
        calls=sum(log.values()),
        names=sum(len(names) for _, names in log.listed),
        tail=None if found is None else found[1] - found[0],
        checkpoint=None if found is None else found[0],
        listings=[names for _, names in log.listed],
    )


def _assert_ledger_listings(cost: Cost, traversals: int) -> None:
    """No listing is past one page, and each tail traversal lists at most two shards from the checkpoint's.

    A listing whose names are all entries of one ledger shard is a shard listing. A traversal is a
    run of shard listings with rising shard numbers; a listing of the same or an earlier shard
    starts the next one. The names of the ledger are compared, not the call order of the threads.
    Listings of anything else are bounded by the page alone; their growth is the equality rows' job.
    """
    assert cost.checkpoint is not None
    first_shard = cost.checkpoint // SHARD_NAMES
    assert max((len(names) for names in cost.listings), default=0) <= SHARD_NAMES, cost.listings
    traversal: list[int] = []
    traversals_seen: list[list[int]] = [traversal]
    for names in cost.listings:
        shards = {int(m.group(1)) for n in names if (m := LEDGER_ENTRY.search(n))}
        assert len(shards) <= 1, f"a listing names the ledger shards {sorted(shards)} at once"
        if not shards:
            continue
        (shard,) = shards
        assert shard >= first_shard, f"shard {shard} listed before the checkpoint's {first_shard}"
        if traversal and shard <= traversal[-1]:
            traversal = []
            traversals_seen.append(traversal)
        traversal.append(shard)
    shard_listings = [t for t in traversals_seen if t]
    assert all(len(t) <= 2 for t in shard_listings), (
        f"a traversal lists more than 2 shards: {shard_listings}"
    )
    assert len(shard_listings) <= traversals, f"{len(shard_listings)} traversals: {shard_listings}"


@pytest.mark.unit
@pytest.mark.usefixtures("pinned_heartbeats")
@pytest.mark.parametrize("tail", TAILS, ids=lambda tail: f"tail{tail}")
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
@pytest.mark.parametrize(("op", "extra", "adds", "traversals"), COST_ROWS)
def test_cost_of_a_path_is_the_same_at_any_ledger_shard_and_within_its_formula(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ledger_histories: Callable[[str, int | str, int], Path],
    op: Op,
    extra: Callable[[int, int], int],
    adds: bool,
    traversals: int,
    driver: str,
    tail: int,
) -> None:
    """Driver calls and listed names at ledger head 2010 equal those at 1010, and fit the formula."""
    tail = TWO_ENTRY_TAIL if tail and op is _DELETE_OP else tail
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver], root=tmp_path)
    cost = {
        head: _cost_of(op, ledger_histories(driver, head, tail), tmp_path / str(head), log, driver)
        for head in PRIOR_HEADS
    }
    empty = _cost_of(op, ledger_histories(driver, 0, 0), tmp_path / "empty", log, driver)
    own = empty.calls if adds else 0
    low, high = (cost[head] for head in PRIOR_HEADS)
    assert high.calls == low.calls, (low[:3], high[:3])
    assert high.names == low.names, (low[:3], high[:3])
    assert low.calls <= own + extra(tail, 1), (low.calls, own, extra(tail, 1))
    assert (low.tail, high.tail) == (tail, tail), (
        "the histories hold no ledger with this checkpoint tail"
    )
    for met in (low, high):
        _assert_ledger_listings(met, traversals)


@pytest.mark.unit
@pytest.mark.usefixtures("pinned_heartbeats")
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
@pytest.mark.parametrize(("op", "extra", "adds", "traversals"), COST_ROWS)
def test_cost_of_a_tail_across_a_shard_boundary_lists_at_most_two_shards(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ledger_histories: Callable[[str, int | str, int], Path],
    op: Op,
    extra: Callable[[int, int], int],
    adds: bool,
    traversals: int,
    driver: str,
) -> None:
    """A checkpoint at 1990 and a head at 2010: each tail traversal lists at most 2 x 1000 names."""
    tail = TWO_ENTRY_TAIL if op is _DELETE_OP else TAILS[1]
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver], root=tmp_path)
    met = _cost_of(op, ledger_histories(driver, "cross", tail), tmp_path / "x", log, driver)
    empty = _cost_of(op, ledger_histories(driver, 0, 0), tmp_path / "empty", log, driver)
    own = empty.calls if adds else 0
    assert met.calls <= own + extra(tail, 2), (met.calls, own, extra(tail, 2))
    assert met.tail == tail, "the history holds no ledger with this checkpoint tail"
    _assert_ledger_listings(met, traversals)


@pytest.mark.unit
@pytest.mark.usefixtures("pinned_heartbeats")
@pytest.mark.parametrize("tail", TAILS, ids=lambda tail: f"tail{tail}")
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_runs_list_requests_stay_under_a_ceiling_that_ignores_history_length(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ledger_histories: Callable[[str, int | str, int], Path],
    driver: str,
    tail: int,
) -> None:
    """`chunks runs list` makes the same requests at head 1010, at head 2010 and across a shard boundary, but for two terms.

    The listing reads each `~runs` bucket that the checkpoint holds once, and the histories fill
    251 and 256 of the 256 buckets, so the calls differ by that number of buckets. A tail that
    crosses a shard boundary lists one more ledger shard. Without those two terms the calls are
    equal: no request is made per run, where a reader of every run record makes 1010 at head 1010.
    The ceiling is therefore not a fixed number: it is the count at the shorter history plus
    those two terms.
    """
    op = _cli_op("runs", "list", "-f", "json", chunks=True)
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver], root=tmp_path)
    left_over: dict[int | str, int] = {}
    for head in [*PRIOR_HEADS, *(["cross"] if tail else [])]:
        met = _cost_of(op, ledger_histories(driver, head, tail), tmp_path / str(head), log, driver)
        assert met.tail == tail, "the history holds no ledger with this checkpoint tail"
        _assert_ledger_listings(met, 1)
        buckets = len(_run_buckets(tmp_path / str(head) / "cube.zarr"))
        shards = log.touching(r"/\.firecube/ledger(/|$)", "ls", "find")
        left_over[head] = met.calls - buckets - shards
    assert len(set(left_over.values())) == 1, left_over


@pytest.mark.unit
@pytest.mark.usefixtures("pinned_heartbeats")
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_cost_long_tail_checkpoint_write_is_the_same_at_any_ledger_shard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ledger_histories: Callable[[str, int | str, int], Path],
    driver: str,
) -> None:
    """The writer that sees a tail longer than 2K writes a checkpoint for the same calls and names at head 2030 as at 1030 (the bounds table: constant in R)."""
    tail = TAILS[1]

    def commit_twice(cube: Path, driver: str, log: RequestLog) -> None:
        hint = cube / ".firecube" / "checkpoint" / "_hint.json"
        before = json.loads(hint.read_text())["N"]
        manager = _open_manager(cube, driver)
        try:
            log.clear()
            for run_id in ("probe-1", "probe-2"):
                manager.record_run_started(**_run_record(run_id))
                manager.record_run_terminal(**_run_record(run_id), status="complete")
        finally:
            manager.close()
        assert json.loads(hint.read_text())["N"] > before, "no checkpoint was written"

    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver], root=tmp_path)
    low, high = (
        _cost_of(
            commit_twice, ledger_histories(driver, head, tail), tmp_path / str(head), log, driver
        )
        for head in PRIOR_HEADS
    )
    assert (high.calls, high.names) == (low.calls, low.names), (low[:3], high[:3])


def _as_v2(cube: Path) -> None:
    """Turn a cube recorded by this version into the store of v0.1.8: no ledger, runs not numbered."""
    firecube = cube / ".firecube"
    for name in ("ledger", "checkpoint", "attempts"):
        shutil.rmtree(firecube / name, ignore_errors=True)
    (firecube / "schema.json").write_text(json.dumps({"schema_version": "v2"}))
    for path in firecube.glob("runs/*/run.json"):
        record = json.loads(path.read_text())
        path.write_text(json.dumps({k: v for k, v in record.items() if k not in _LEDGER_FIELDS}))


_LEDGER_FIELDS = ("attempt", "ledger_number")


@pytest.mark.unit
@pytest.mark.usefixtures("pinned_heartbeats")
@pytest.mark.parametrize("prior_runs", (10, 100))
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_cost_first_write_numbers_every_prior_run_within_one_scan_and_one_create_per_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver: str, prior_runs: int
) -> None:
    """The first write on a v2 store numbers every prior run in the ledger for one scan and R creates."""
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver], root=tmp_path)
    write = _ingest_op("--slot-start", "0", "--slot-end", "100")
    calls = {}
    for runs in (0, prior_runs):
        (tmp_path / str(runs)).mkdir()
        cube = _cube_with_prior_runs(tmp_path / str(runs), runs, driver)[0]
        _as_v2(cube)
        write(cube, driver, log)
        calls[runs] = sum(log.values())
    bound = (
        calls[0]
        + (FULL_SCAN_PER_RUN + CREATE_PER_RUN) * prior_runs
        + UPGRADE_FIXED_CALLS
        + min(prior_runs, CHECKPOINT_RUNS_BUCKETS)
    )
    assert calls[prior_runs] <= bound, (calls, bound)
    firecube = cube / ".firecube"
    schema = json.loads((firecube / "schema.json").read_text())
    numbered = {json.loads(p.read_text())["run_id"] for p in (firecube / "ledger").rglob("*.json")}
    assert (schema.get("schema_version"), schema.get("layout")) == ("v3", "ledger-v1"), schema
    assert {f"prior-{i:04d}" for i in range(prior_runs)} <= numbered


@pytest.mark.unit
@pytest.mark.usefixtures("pinned_heartbeats")
@pytest.mark.parametrize("driver", sorted(DRIVER_CLASSES))
def test_cost_delete_admits_without_reading_retained_released_claims(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver: str
) -> None:
    """`chunks delete` makes the same driver calls with 10 and with 20 retained released claim records, which S3 keeps after a release."""
    source = _seed_cube(tmp_path, driver)
    log = count_driver_requests(monkeypatch, *DRIVER_CLASSES[driver], root=tmp_path)
    calls = {}
    for retained in (10, 20):
        cube = _copy(source, tmp_path / f"retained-{retained}")
        claims = cube / ".firecube" / "claims"
        claims.mkdir(exist_ok=True)
        for index in range(retained):
            domain = WriteDomain("p", "zarr_region", f"data:slot={index}")
            record = {"domain": domain.identifier, "owner_id": f"released-{index}", "state": "released", "acquired_at": 1.0, "last_heartbeat_at": 2.0, "revision": f"r{index}"}  # fmt: skip
            (claims / domain.claim_name).write_text(json.dumps(record))
        _DELETE_OP(cube, driver, log)
        calls[retained] = sum(log.values())
    assert calls[20] == calls[10], calls


@pytest.mark.unit
def test_cost_chunks_delete_span_pins_calls(tmp_path: Path, driver_requests: RequestLog) -> None:
    op = _cli_op("delete-span", "--run-id", "seed-span", "--yes-i-really-mean-it", chunks=True)
    op(_seed_cube(tmp_path, "fsspec"), "fsspec", driver_requests)
    assert sum(driver_requests.values()) == 146, dict(driver_requests)  # measured, fsspec


@pytest.mark.unit
@pytest.mark.usefixtures("pinned_heartbeats")
def test_resume_ingest_reads_only_the_blocks_of_its_own_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver_requests: RequestLog
) -> None:
    """A resume ingest of 24 new slots makes the same storage requests on a store with ten times the stored slots.

    Both stores hold the same number of runs and the same ten-slot span in a run after the newest
    checkpoint, so the ledger head is not on a checkpoint and the tail holds a span. The larger
    store adds stored slots in blocks of the slot index that the ingest does not touch.
    One slot per chunk lets the 24 slots start anywhere.
    """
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

    def seeded(name: str, spans: int, slots_per_span: int) -> Path:
        (tmp_path / name).mkdir()
        cube, _ = _cube_with_prior_runs(tmp_path / name, 0)

        def record(run_id: str, ranges: list[tuple[int, int]]) -> None:
            manager = _open_manager(cube, "fsspec")
            try:
                manager.record_run_started(**_run_record(run_id))
                for index, (first, last) in enumerate(ranges):
                    coverage = SpanCoverage(
                        group="data", arrays=["data"], time_index_ranges=[[first, last]]
                    )
                    meta = {"plugin": DIRECT_PLUGIN, "group": "data"}
                    manager.record_span(
                        "p",
                        run_id,
                        f"batch-{index}",
                        "data",
                        "active",
                        coverage=coverage,
                        meta=meta,
                    )
                manager.record_run_terminal(**_run_record(run_id), status="complete")
            finally:
                manager.close()

        record(
            "stored",
            [(200 + i * slots_per_span, 199 + (i + 1) * slots_per_span) for i in range(spans)],
        )
        while _head(cube) % CHECKPOINT_EVERY != 0 or _head(cube) < CHECKPOINT_EVERY:
            _add_runs(cube, "fsspec", 1)
        # A run with spans after the newest checkpoint: a question about slots must look past it.
        record("latest", [(180, 189)])
        assert _head(cube) % CHECKPOINT_EVERY != 0, "the head sits on a checkpoint"
        return cube

    def resume_requests(cube: Path) -> int:
        driver_requests.clear()
        argv = [
            "ingest",
            DIRECT_PLUGIN,
            "--input-data",
            "file:///tmp",
            *_cube_flags(cube, "fsspec"),
        ]
        argv += ["--option", "no_progress=true", "--option", "resume_existing=true"]
        ingested = CliRunner().invoke(cli, [*argv, "--slot-start", "150", "--slot-end", "174"])
        assert ingested.exit_code == 0, ingested.output
        stored = cast("Any", zarr.open_group(store=str(cube), mode="r", zarr_format=3)["data/data"])
        assert [float(v) for v in stored[150:174, 0]] == [float(slot) for slot in range(150, 174)]
        return sum(driver_requests.values())

    small, large = seeded("small", 1, 800), seeded("large", 8, 1000)
    assert _head(small) == _head(large), "the two stores hold different numbers of runs"

    requests = {"small": resume_requests(small), "large": resume_requests(large)}

    assert requests["large"] == requests["small"], requests


# A run whose summary a fold missed costs two reads per listing: its ledger entry and its
# run.json. Each test below ends the run, then asks a fresh manager for the listing and counts
# the reads of that one run's run.json; a stored summary is what makes that count zero.
LAGGING = "slow"
STUCK = "stuck"
RUN_JSON_READS = ("open", "read_bytes", "read_snapshot")


def _complete(manager: ChunkManager, run_id: str) -> None:
    manager.record_run_started(**_run_record(run_id))
    manager.record_run_terminal(**_run_record(run_id), status="complete")


def _complete_many(manager: ChunkManager, prefix: str, count: int) -> None:
    for index in range(count):
        _complete(manager, f"{prefix}-{index}")


def _run_buckets(cube: Path) -> dict[str, Any]:
    """The ``~runs`` buckets that the newest checkpoint names, by bucket; none without a checkpoint."""
    checkpoint = cube / ".firecube" / "checkpoint"
    if not (checkpoint / "_hint.json").is_file():
        return {}
    number = int(json.loads((checkpoint / "_hint.json").read_text())["N"])
    manifest_file = checkpoint / "manifests" / f"{number // 10000:08d}" / f"{number:020d}.json"
    return json.loads(manifest_file.read_text())["records"].get("~runs", {})


def _stored_summary(cube: Path, run_id: str) -> dict[str, Any] | None:
    """The run summary that the newest checkpoint stores for ``run_id``; None when it has none."""
    ref = _run_buckets(cube).get(bucket_of(f"run_{run_id}"))
    if ref is None:
        return None
    block = json.loads(gzip.decompress((cube / ".firecube" / ref["key"]).read_bytes()))
    return block.get("summaries", {}).get(run_id)


def _listed_without_reading_run_json(
    cube: Path, driver_requests: RequestLog, *run_ids: str, label: str = "p"
) -> dict[str, str]:
    """List the runs with a fresh manager; each of ``run_ids`` must come from a stored summary.

    The listing reads the run.json of every run that still has an attempt marker, summary or
    not, so no marker of ``run_ids`` may be left when the listing is measured.
    """
    attempts = cube / ".firecube" / "attempts"
    marked = [r for r in run_ids if list(attempts.glob(f"{r}~*.json"))]
    assert marked == [], f"attempt markers are left for {marked}"
    binding = make_test_binding(cube.parent, product=cube.name, label=label)
    with closing(ChunkManager(binding=binding, workspace=cube.parent)) as manager:
        driver_requests.clear()
        listed = {run.run_id: run.status for run in manager.list_runs(product=label)}
    pattern = r"/runs/{}/run\.json$"
    reads = {
        r: driver_requests.touching(pattern.format(re.escape(r)), *RUN_JSON_READS) for r in run_ids
    }
    assert {r: n for r, n in reads.items() if n} == {}, "run.json reads of the listing, by run"
    missing = [r for r in run_ids if _stored_summary(cube, r) is None]
    assert missing == [], f"no summary is stored for {missing}"
    return listed


def _checkpoint_folds_the_entry_before_run_json_catches_up(
    monkeypatch: pytest.MonkeyPatch, cube: Path
) -> tuple[ChunkManager, ChunkManager]:
    """``slow`` ends while another writer numbers entry 10: the checkpoint folds ``slow``'s entry first.

    The other writer completes nine runs between ``slow``'s ledger entry (number 1) and the
    final write of ``slow``'s run.json, so the checkpoint at 10 sees a run.json that still says
    ``started``. Returns the owner and the other manager, with the head at 10.
    """
    owner, other = _open_manager(cube, "fsspec"), _open_manager(cube, "fsspec")
    real = LedgerRunWriter._write_own_record
    fired: list[bool] = []

    def write_own_record(self: Any, payload: dict[str, Any], *, final: bool = False) -> None:
        if final and self._run_id == LAGGING and not fired:
            fired.append(True)
            _complete_many(other, "early", 9)
        real(self, payload, final=final)

    with monkeypatch.context() as patched:
        patched.setattr(LedgerRunWriter, "_write_own_record", write_own_record)
        _complete(owner, LAGGING)
    assert _head(cube) == 10, "the other writer did not number entry 10"
    assert _stored_summary(cube, LAGGING) is None, "the checkpoint summarized a run.json that lags"
    return owner, other


@pytest.mark.unit
def test_missed_summary_is_written_when_a_later_fold_rewrites_the_block_of_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver_requests: RequestLog
) -> None:
    """A run that run.json lagged at its fold gets its summary at the next fold of its ``~runs`` block."""
    cube = tmp_path / "cube.zarr"
    owner, other = _checkpoint_folds_the_entry_before_run_json_catches_up(monkeypatch, cube)
    same_block = next(
        f"mate-{i}"
        for i in itertools.count()
        if bucket_of(f"run_mate-{i}") == bucket_of(f"run_{LAGGING}")
    )
    try:
        _complete(other, same_block)
        _complete_many(other, "late", 9)
    finally:
        owner.close()
        other.close()
    assert _head(cube) == 20

    listed = _listed_without_reading_run_json(cube, driver_requests, LAGGING)

    assert listed[LAGGING] == "complete"


@pytest.mark.unit
def test_missed_summary_is_written_by_compact_rebuild_at_an_unmoved_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver_requests: RequestLog
) -> None:
    """``chunks compact rebuild`` at the head of the existing checkpoint gives a run whose run.json caught up its summary."""
    cube = tmp_path / "cube.zarr"
    owner, other = _checkpoint_folds_the_entry_before_run_json_catches_up(monkeypatch, cube)
    try:
        other.write_checkpoint("p")
    finally:
        owner.close()
        other.close()
    assert _head(cube) == 10

    listed = _listed_without_reading_run_json(cube, driver_requests, LAGGING)

    assert listed[LAGGING] == "complete"


def _abandon_by_id(owner: ChunkManager, other: ChunkManager) -> None:
    owner.record_run_started(**_run_record(STUCK))
    _complete_many(other, "done", 9)
    other.abandon_run(product="p", run_id=STUCK, reason="stopped")
    # The stopped owner leaves the tombstoned marker; only the sweep of a stale marker retires
    # it, and it numbers nothing for a run that is abandoned already.
    real = time.time
    with patch.object(time, "time", lambda: real() + 4000):
        other.abandon_stale_runs(product="p", reason="sweep", dry_run=False)


def _abandon_by_the_stale_sweep(owner: ChunkManager, other: ChunkManager) -> None:
    owner.record_run_started(**_run_record(STUCK))
    _complete_many(other, "done", 9)
    real = time.time
    with patch.object(time, "time", lambda: real() + 4000):
        swept = other.abandon_stale_runs(product="p", reason="sweep", dry_run=False)
    assert swept.abandoned == [STUCK], swept


def _completion_that_loses_to_the_window(owner: ChunkManager, other: ChunkManager) -> None:
    """The completion's entry is numbered more than the ledger window after the head it saw, so it is void and the attempt is abandoned at once."""
    owner.record_run_started(**_run_record(STUCK))
    real = LedgerRunWriter._write_commit_marker
    fired: list[bool] = []

    def write_commit_marker(self: Any, seen: int, op: str) -> None:
        real(self, seen, op)
        if not fired:
            fired.append(True)
            _complete_many(other, "done", 1008)

    with (
        patch.object(LedgerRunWriter, "_write_commit_marker", write_commit_marker),
        pytest.raises(RunAlreadyTerminalError, match="abandoned"),
    ):
        owner.record_run_terminal(**_run_record(STUCK), status="complete")


@pytest.mark.unit
@pytest.mark.parametrize(
    "end",
    [_abandon_by_id, _abandon_by_the_stale_sweep, _completion_that_loses_to_the_window],
    ids=lambda end: end.__name__.removeprefix("_"),
)
def test_missed_summary_of_an_abandoned_run_is_written_when_its_abandon_is_a_multiple_of_ten(
    tmp_path: Path, driver_requests: RequestLog, end: Callable[[ChunkManager, ChunkManager], None]
) -> None:
    """The abandon that takes a ledger number that is a multiple of ten publishes the checkpoint, and the abandoned run has its summary."""
    cube = tmp_path / "cube.zarr"
    owner, other = _open_manager(cube, "fsspec"), _open_manager(cube, "fsspec")
    try:
        end(owner, other)
    finally:
        owner.close()
        other.close()
    assert _head(cube) % CHECKPOINT_EVERY == 0

    listed = _listed_without_reading_run_json(cube, driver_requests, STUCK)

    assert listed[STUCK] == "abandoned"


@pytest.mark.unit
def test_missed_summary_of_an_upgraded_run_is_built_by_the_upgrade(
    tmp_path: Path, driver_requests: RequestLog
) -> None:
    """The checkpoint that the upgrade of a v0.1.8 store writes holds a summary of each run it numbered."""
    cube = tmp_path / "cube.zarr"
    shutil.copytree(Path(__file__).parents[1] / "fixtures" / "stores" / "v018-minimal", cube)
    label = "store.zarr"  # the label that the fixture's run records carry
    binding = make_test_binding(tmp_path, product=cube.name, label=label)
    with closing(ChunkManager(binding=binding, workspace=tmp_path)) as manager:
        record = {**_run_record("first-write"), "product": label}
        manager.record_run_started(**record)  # the first write upgrades the store
        manager.record_run_terminal(**record, status="complete")
    ended = ["run-complete-0", "run-complete-1", "run-complete-2", "run-failed"]

    listed = _listed_without_reading_run_json(cube, driver_requests, *ended, label=label)

    assert [listed[run_id] for run_id in ended] == ["complete"] * 3 + ["failed"]
