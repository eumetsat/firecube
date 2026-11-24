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

"""Unit tests for ChunkManager functionality."""

from __future__ import annotations

import inspect
import json
import logging
import os
import re
import tempfile
import time
from collections.abc import Callable, Iterable
from contextlib import ExitStack, closing
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

import firecube.core.controlplane as controlplane_package
from firecube.cli._errors import render
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager, SpanCoverage, SpanInfo, build_span_entry
from firecube.core.controlplane import types as controlplane_types
from firecube.core.controlplane._ledger import AttemptHeartbeat
from firecube.core.controlplane._run_state import RunState
from firecube.core.controlplane.manager import (
    JournaledRunsUnreadableError,
    RunJournalUnreadableError,
    maintenance_refusal_message,
)
from firecube.core.controlplane.releases import StoredRelease
from firecube.core.controlplane.types import (
    INDEX_CURRENT_FILENAME,
    INDEX_DIRNAME,
    KeyWrite,
    ResolvedIndexRecord,
    WriteDomain,
    canonical_json_bytes,
    exclusive_maintenance_domain,
)
from firecube.core.errors import ClaimConflictError, ManifestError
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.zarr._journal import JournaledRun
from firecube.maintenance.zarr.metadata import revision_history
from firecube.maintenance.zarr.rechunk import journal as rechunk_journal
from firecube.maintenance.zarr.rechunk.plan import _Document
from tests.helpers.cli_hints import run_hint
from tests.helpers.rows import table_row
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import CountingFilesystem, make_counting_local_fs


def _chunk_manager(workspace, base_uri: str | None = None) -> ChunkManager:
    if base_uri is None:
        product_uri = StorageUri.from_local_path(workspace / "__firecube_controlplane__")
    else:
        parsed_base = (
            StorageUri.parse(base_uri)
            if "://" in base_uri
            else StorageUri.from_local_path(base_uri)
        )
        product_uri = parsed_base.join("__firecube_controlplane__")
    binding = StorageBinding(
        identity=ProductIdentity.from_uri(product_uri, "zarr", product_name="control_product"),
        driver=StorageDriverConfig(),
    )
    return ChunkManager(binding=binding, workspace=workspace)


def _record_completed_span_run(
    manager: ChunkManager,
    *,
    product: str,
    run_id: str,
    group: str,
    batch_id: str,
    status: str = "active",
    plugin: str = "test",
    time_min: str | None = "2024-01-01T00:00:00",
    time_max: str | None = "2024-01-02T00:00:00",
) -> None:
    manager.record_run_started(
        product=product,
        run_id=run_id,
        output_path=str(manager.workspace / product),
        output_format="zarr",
        size=0,
        meta={"plugin": plugin},
    )
    coverage = None
    if status == "active":
        coverage = SpanCoverage(
            group=group,
            arrays=[f"{group}/FWI"],
            time_index_ranges=[[0, 1]],
            time_min=time_min,
            time_max=time_max,
        )
    meta = {"plugin": plugin, "group": group}
    if time_min is not None:
        meta["time_min"] = time_min
    if time_max is not None:
        meta["time_max"] = time_max
    manager.record_span(
        product=product,
        run_id=run_id,
        batch_id=batch_id,
        group=group,
        status=status,
        reason=None if status == "active" else status,
        coverage=coverage,
        meta=meta,
    )
    manager.record_run_terminal(
        product=product,
        run_id=run_id,
        output_path=str(manager.workspace / product),
        output_format="zarr",
        size=1,
        meta={"plugin": plugin},
        status="complete",
    )


def _record_started_run(
    manager: ChunkManager,
    *,
    product: str,
    run_id: str,
) -> None:
    manager.record_run_started(
        product=product,
        run_id=run_id,
        output_path=str(manager.workspace / product),
        output_format="zarr",
        size=0,
        meta={"plugin": "test"},
    )


def _kill_writer(root: Path, run_id: str) -> None:
    """Make the writer of ``run_id`` look dead: its marker's heartbeat is an hour old.

    A run is stale by the heartbeat of its attempt marker, and an abandoned run's tombstoned
    marker is removed only by the stale sweep.
    """
    for marker in root.rglob(f"attempts/{run_id}~*.json"):
        document = json.loads(marker.read_text(encoding="utf-8"))
        document["hb"] = time.time() - 3600
        marker.write_text(json.dumps(document), encoding="utf-8")


def _chunk_group(chunk: SpanInfo) -> str:
    assert chunk.meta is not None
    return str(chunk.meta["group"])


@pytest.mark.unit
class TestChunkManager:
    def test_manifest_discovery(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-msg",
            group="F024",
            batch_id="batch-001",
        )
        _record_completed_span_run(
            manager,
            product="goes_aod",
            run_id="run-goes",
            group="AOD",
            batch_id="batch-001",
        )

        manifests = manager.discover_manifests()

        assert len(manifests) == 2
        assert (
            StorageUri.from_local_path(temp_workspace / "test_product" / ".firecube").to_str()
            in manifests
        )
        assert (
            StorageUri.from_local_path(temp_workspace / "goes_aod" / ".firecube").to_str()
            in manifests
        )

    def test_list_all_chunks(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="F024",
            batch_id="batch-001",
        )
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-002",
            group="F048",
            batch_id="batch-002",
            status="skipped",
        )

        all_chunks = manager.list_spans(product="test_product")

        assert len(all_chunks) == 2
        assert {chunk.chunk_type for chunk in all_chunks} == {"span"}

    def test_filter_by_product_does_not_scan_all_manifests(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="F024",
            batch_id="batch-001",
        )

        def _fail_discovery():
            raise AssertionError(
                "discover_manifests() should not be called for product-scoped list"
            )

        manager.repo.discover_manifests = _fail_discovery  # type: ignore[method-assign]

        chunks = manager.list_spans(product="test_product")

        assert len(chunks) == 1

    def test_filter_by_pattern(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="F024",
            batch_id="batch-001",
        )
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-002",
            group="F120",
            batch_id="batch-002",
        )

        f024_chunks = manager.list_spans(product="test_product", pattern="span_*_F024")

        assert len(f024_chunks) == 1
        assert f024_chunks[0].meta is not None
        assert f024_chunks[0].meta["group"] == "F024"

    def test_filter_by_chunk_type(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="F024",
            batch_id="batch-001",
        )

        span_entries = manager.list_spans(product="test_product", chunk_type="span")
        run_entries = manager.list_spans(product="test_product", chunk_type="run")

        assert len(span_entries) == 1
        assert len(run_entries) == 1
        assert run_entries[0].chunk_type == "run"

    def test_list_spans_time_range_filters(self, subtests: Any, temp_workspace: Path) -> None:
        # Q2 ends exactly on the time_max_before bound and starts exactly on the
        # time_min_after bound: both bounds are inclusive.
        quarters = (
            ("Q1", "2024-01-01T00:00:00", "2024-03-31T23:59:59"),
            ("Q2", "2024-04-01T00:00:00", "2024-06-01T00:00:00"),
            ("Q3", "2024-07-01T00:00:00", "2024-09-30T23:59:59"),
        )
        rows: tuple[tuple[str, dict[str, Any], set[str]], ...] = (
            (
                "test_list_spans_time_range_time_min_after",
                {"time_min_after": "2024-04-01T00:00:00"},
                {"Q2", "Q3"},
            ),
            (
                "test_list_spans_time_range_time_max_before",
                {"time_max_before": "2024-06-01T00:00:00"},
                {"Q1", "Q2"},
            ),
            (
                "test_list_spans_time_overlap_returns_partial_matches",
                {"time_overlaps": ("2024-02-01T00:00:00", "2024-05-01T00:00:00")},
                {"Q1", "Q2"},
            ),
        )
        for row_id, query, expected in rows:
            with table_row(subtests, row_id, temp_workspace) as (workdir, _):
                manager = _chunk_manager(workdir)
                for n, (group, time_min, time_max) in enumerate(quarters, start=1):
                    _record_completed_span_run(
                        manager,
                        product="test_product",
                        run_id=f"run-00{n}",
                        group=group,
                        batch_id=f"batch-00{n}",
                        time_min=time_min,
                        time_max=time_max,
                    )

                chunks = manager.list_spans(product="test_product", chunk_type="span", **query)

                assert len(chunks) == 2
                assert {_chunk_group(chunk) for chunk in chunks} == expected

    def test_list_spans_time_overlap_excludes_non_overlapping_spans(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="Q1",
            batch_id="batch-001",
            time_min="2024-01-01T00:00:00",
            time_max="2024-03-31T23:59:59",
        )

        chunks = manager.list_spans(
            product="test_product",
            chunk_type="span",
            time_overlaps=("2024-04-01T00:00:00", "2024-06-01T00:00:00"),
        )

        assert chunks == ()

    def test_list_spans_time_range_excludes_records_without_time_meta(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="WITH-TIME",
            batch_id="batch-001",
            time_min="2024-04-01T00:00:00",
            time_max="2024-06-30T23:59:59",
        )
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-002",
            group="WITHOUT-TIME",
            batch_id="batch-002",
            time_min=None,
            time_max=None,
        )

        min_after = manager.list_spans(
            product="test_product",
            chunk_type="span",
            time_min_after="2024-04-01T00:00:00",
        )
        max_before = manager.list_spans(
            product="test_product",
            chunk_type="span",
            time_max_before="2024-07-01T00:00:00",
        )
        overlaps = manager.list_spans(
            product="test_product",
            chunk_type="span",
            time_overlaps=("2024-04-01T00:00:00", "2024-05-01T00:00:00"),
        )

        assert {_chunk_group(chunk) for chunk in min_after} == {"WITH-TIME"}
        assert {_chunk_group(chunk) for chunk in max_before} == {"WITH-TIME"}
        assert {_chunk_group(chunk) for chunk in overlaps} == {"WITH-TIME"}

    def test_list_spans_time_range_combines_with_other_filters(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="F024",
            batch_id="batch-001",
            time_min="2024-04-01T00:00:00",
            time_max="2024-04-15T23:59:59",
        )
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-002",
            group="F024",
            batch_id="batch-002",
            status="skipped",
            time_min="2024-04-10T00:00:00",
            time_max="2024-04-20T23:59:59",
        )
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-003",
            group="F048",
            batch_id="batch-003",
            time_min="2024-04-10T00:00:00",
            time_max="2024-04-20T23:59:59",
        )

        chunks = manager.list_spans(
            product="test_product",
            chunk_type="span",
            status="active",
            meta={"group": "F024"},
            time_min_after="2024-04-01T00:00:00",
        )

        assert len(chunks) == 1
        assert _chunk_group(chunks[0]) == "F024"
        assert chunks[0].status == "active"

    def test_span_coverage_timestamps_written(self, subtests: Any, temp_workspace: Path) -> None:
        rows = (
            ("test_span_coverage_timestamps_written_counts_ranges", [[0, 9], [20, 29]], 20),
            ("test_span_coverage_timestamps_written_single_timestamp", [[0, 0]], 1),
            ("test_span_coverage_timestamps_written_empty_ranges", [], 0),
        )
        for row_id, ranges, expected in rows:
            with table_row(subtests, row_id, temp_workspace):
                coverage = SpanCoverage(group="G", arrays=["G/x"], time_index_ranges=ranges)

                assert coverage.timestamps_written == expected

    def test_build_span_entry_includes_timestamps_written(self):
        entry = build_span_entry(
            run_id="run-001",
            batch_id="batch-001",
            group="G",
            meta={"plugin": "test"},
            arrays=["G/x"],
            time_index_ranges=[[0, 9], [20, 29]],
        )

        assert entry["span"]["timestamps_written"] == 20

    def test_chunk_info_exposes_span_timestamps_written(self):
        chunk = SpanInfo(
            key="span_run-001_batch-001_G",
            product="test_product",
            chunk_type="span",
            size=0,
            timestamp=0.0,
            manifest_path="/tmp/manifest.jsonl",
            record={"span": {"timestamps_written": 20}},
        )

        assert chunk.timestamps_written == 20

    def test_list_runs_filters(self, subtests: Any, temp_workspace: Path) -> None:
        # (row id, list_runs filter, expected run id, expected status, expected is_terminal)
        rows: tuple[tuple[str, dict[str, Any], str, str, bool], ...] = (
            (
                "test_list_runs_filters_by_status_started",
                {"status": "started"},
                "run-started",
                "started",
                False,
            ),
            (
                "test_unfinished_runs_names_only_the_started_run",
                {"unfinished": True},
                "run-started",
                "started",
                False,
            ),
            (
                "test_list_runs_filters_by_status_complete",
                {"status": "complete"},
                "run-complete",
                "complete",
                True,
            ),
        )
        for row_id, query, run_id, status, terminal in rows:
            with table_row(subtests, row_id, temp_workspace) as (workdir, _):
                manager = _chunk_manager(workdir)
                _record_started_run(manager, product="P", run_id="run-started")
                _record_completed_span_run(
                    manager,
                    product="P",
                    run_id="run-complete",
                    group="F024",
                    batch_id="batch-001",
                )
                manager.record_run_terminal(
                    product="P",
                    run_id="run-failed",
                    output_path=str(manager.workspace / "P"),
                    output_format="zarr",
                    size=0,
                    meta={"plugin": "test"},
                    status="failed",
                    error="boom",
                )
                _record_started_run(manager, product="P", run_id="run-abandoned")
                manager.abandon_run(product="P", run_id="run-abandoned", reason="stale")
                _kill_writer(workdir, "run-abandoned")
                manager.abandon_stale_runs(product="P", reason="sweep", dry_run=False)

                if query == {"unfinished": True}:
                    runs = manager.unfinished_runs(product="P").runs
                else:
                    runs = manager.list_runs(product="P", **query)

                assert [run.status for run in runs] == [status]
                assert [run.run_id for run in runs] == [run_id]
                assert [run.is_terminal for run in runs] == [terminal]

    def test_list_runs_empty_product_returns_empty_list(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)

        assert manager.list_runs(product="P") == []

    def test_time_coverage_summary_aggregates_per_group(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="P",
            run_id="run-001",
            group="G1",
            batch_id="batch-001",
            time_min="2024-01-03T00:00:00",
            time_max="2024-01-05T00:00:00",
        )
        _record_completed_span_run(
            manager,
            product="P",
            run_id="run-002",
            group="G1",
            batch_id="batch-002",
            time_min="2024-01-01T00:00:00",
            time_max="2024-01-04T00:00:00",
        )
        _record_completed_span_run(
            manager,
            product="P",
            run_id="run-003",
            group="G2",
            batch_id="batch-003",
            time_min="2024-02-01T00:00:00",
            time_max="2024-02-03T00:00:00",
        )

        time_coverage_summary = manager.time_coverage_summary
        summary = time_coverage_summary(product="P")

        assert len(summary) == 2
        assert summary[0] == {
            "group": "G1",
            "time_min": "2024-01-01T00:00:00",
            "time_max": "2024-01-05T00:00:00",
            "span_count": 2,
            "total_timestamps_written": 4,
        }
        assert summary[1] == {
            "group": "G2",
            "time_min": "2024-02-01T00:00:00",
            "time_max": "2024-02-03T00:00:00",
            "span_count": 1,
            "total_timestamps_written": 2,
        }

    def test_time_coverage_summary_filters_by_meta(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="P",
            run_id="run-001",
            group="G1",
            batch_id="batch-001",
            plugin="test",
        )
        _record_completed_span_run(
            manager,
            product="P",
            run_id="run-002",
            group="G2",
            batch_id="batch-002",
            plugin="other",
        )

        time_coverage_summary = manager.time_coverage_summary
        summary = time_coverage_summary(product="P", meta={"plugin": "test"})

        assert summary == [
            {
                "group": "G1",
                "time_min": "2024-01-01T00:00:00",
                "time_max": "2024-01-02T00:00:00",
                "span_count": 1,
                "total_timestamps_written": 2,
            }
        ]

    def test_time_coverage_summary_empty_product_returns_empty_list(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)

        time_coverage_summary = manager.time_coverage_summary
        assert time_coverage_summary(product="P") == []

    def test_time_coverage_summary_sorted_by_group(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="P",
            run_id="run-001",
            group="G2",
            batch_id="batch-001",
        )
        _record_completed_span_run(
            manager,
            product="P",
            run_id="run-002",
            group="G1",
            batch_id="batch-002",
        )

        time_coverage_summary = manager.time_coverage_summary
        summary = time_coverage_summary(product="P")

        assert [entry["group"] for entry in summary] == ["G1", "G2"]

    def test_mark_chunks_replaced(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-001",
            group="F024",
            batch_id="batch-001",
        )
        _record_completed_span_run(
            manager,
            product="test_product",
            run_id="run-002",
            group="F048",
            batch_id="batch-002",
        )

        chunks = manager.list_spans(product="test_product", chunk_type="span")
        chunk_keys = [c.key for c in chunks[:1]]

        result = manager.mark_chunks_replaced(chunk_keys, "test_product", 123.0)

        assert result["marked_count"] == 1
        remaining = manager.list_spans(product="test_product", chunk_type="span")
        assert len(remaining) == 1
        assert remaining[0].meta is not None
        assert remaining[0].meta["group"] == "F024" or remaining[0].meta["group"] == "F048"
        assert all(chunk.key not in chunk_keys for chunk in remaining)


@pytest.mark.integration
class TestChunkManagerIntegration:
    def test_base_uri_configuration(self, temp_workspace):
        output_uri = "s3://test-bucket/data"
        manager = _chunk_manager(temp_workspace, output_uri)

        assert manager.base_uri == output_uri

    def test_binding_base_updates_product_and_control_roots(self, temp_workspace):
        manager = _chunk_manager(temp_workspace, "s3://test-bucket/data")

        assert manager.get_product_root("test_product") == "s3://test-bucket/data/test_product"
        assert (
            manager.get_control_root("test_product")
            == "s3://test-bucket/data/test_product/.firecube"
        )

    def test_rebind_setter_is_not_available(self, temp_workspace):
        manager = _chunk_manager(temp_workspace)
        manager.record_run_started(
            product="test_product",
            run_id="run-001",
            output_path=str(temp_workspace / "test_product"),
            output_format="zarr",
            size=0,
            meta={"plugin": "test"},
        )

        with pytest.raises(AttributeError):
            attr_name = "output_base_uri"
            setattr(manager, attr_name, "s3://test-bucket/data")


def _refuse_mkdtemp(*_args: object, **_kwargs: object) -> str:
    raise OSError("no temporary directory may be created")


@pytest.mark.parametrize("explicit", [False, True], ids=["no_workspace", "explicit_workspace"])
def test_manager_answers_questions_when_no_temp_dir_can_be_made_p23fix_c7(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, explicit: bool
) -> None:
    """A manager that never touches its workspace needs no temporary directory to exist."""
    monkeypatch.setattr(tempfile, "mkdtemp", _refuse_mkdtemp)
    workspace = tmp_path / "ws" if explicit else None
    if workspace:
        workspace.mkdir()

    with closing(
        ChunkManager(binding=make_test_binding(tmp_path / "root", product="p"), workspace=workspace)
    ) as manager:
        assert manager.list_runs(product="p") == []


def test_close_removes_only_the_workspace_the_manager_made_p23fix_c7(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An unread workspace leaves no directory, an explicit one survives, an allocated one goes."""
    scratch = tmp_path / "scratch_tmp"
    scratch.mkdir()
    monkeypatch.setenv("TMPDIR", str(scratch))
    monkeypatch.setattr(tempfile, "tempdir", str(scratch))
    binding = make_test_binding(tmp_path / "root", product="p")
    explicit = tmp_path / "ws"
    explicit.mkdir()
    (explicit / "keep.txt").write_text("kept")

    unread = ChunkManager(binding=binding)
    unread.list_runs(product="p")
    assert list(scratch.iterdir()) == [], "constructing and asking made a directory"
    unread.close()
    assert list(scratch.iterdir()) == []

    given = ChunkManager(binding=binding, workspace=explicit)
    assert given.workspace == explicit
    given.close()
    assert (explicit / "keep.txt").read_text() == "kept"
    assert list(scratch.iterdir()) == []

    read = ChunkManager(binding=binding)
    path = read.workspace
    assert path.parent == scratch and path.name.startswith("firecube_chunks_")
    assert path.is_dir() and read.workspace == path
    read.close()
    assert not path.exists()
    assert list(scratch.iterdir()) == []


def _claim(manager, stack, name, owner):
    domain = WriteDomain(product="test_product", category="zarr_region", name=name)
    return stack.enter_context(
        manager.acquire_claim(product="test_product", domain=domain, owner_id=owner)
    )


def test_abandon_releases_only_claims_the_run_owns(temp_workspace):
    product, manager = "test_product", _chunk_manager(temp_workspace)
    with closing(manager), ExitStack() as stack:
        for run_id in ("run-r", "run-r__slot=0-4", "run-r:x"):
            _record_started_run(manager, product=product, run_id=run_id)
        for name, owner in (
            ("grp:slot=0", "run-r:grp:slot=0"),
            ("grp:schema", "run-r:grp"),
            ("grp:slot=1", "run-r__slot=0-4:grp:slot=1"),
            ("grp:slot=2", "run-r:x:grp:slot=2"),
        ):
            _claim(manager, stack, name, owner)
        result = manager.abandon_run(product=product, run_id="run-r", reason="killed writer")
        left = {claim.owner_id for claim in manager.held_claims(product=product)}
        assert left == {"run-r__slot=0-4:grp:slot=1", "run-r:x:grp:slot=2"}
        _claim(manager, stack, "grp:slot=0", "other")
        prefix = f"{product}:zarr_region:"
        assert result["released_claims"] == [f"{prefix}grp:schema", f"{prefix}grp:slot=0"]
        assert result["skipped_claims"] == [f"{prefix}grp:slot=2"]


def test_abandon_of_terminal_run_releases_leftover_claims(temp_workspace):
    product, manager = "test_product", _chunk_manager(temp_workspace)
    with closing(manager), ExitStack() as stack:
        _record_started_run(manager, product=product, run_id="run-r")
        manager.record_run_terminal(
            product=product, run_id="run-r", output_path="o", output_format="zarr",
            size=0, meta={}, status="abandoned",
        )  # fmt: skip
        _claim(manager, stack, "grp:slot=0", "run-r:grp:slot=0")
        result = manager.abandon_run(product=product, run_id="run-r", reason="finish")
        assert manager.held_claims(product=product) == ()
        assert (result["abandoned"], result["status"]) == (False, "abandoned")
        assert result["released_claims"] == [f"{product}:zarr_region:grp:slot=0"]


def test_claim_conflict_names_owner_run_and_clear_command(temp_workspace):
    product, manager = "test_product", _chunk_manager(temp_workspace)
    domain = f"{product}:zarr_region:grp:slot=0"
    with closing(manager), ExitStack() as stack:
        _record_started_run(manager, product=product, run_id="run-r")
        _claim(manager, stack, "grp:slot=0", "run-r:grp:slot=0")
        with pytest.raises(ClaimConflictError) as excinfo:
            _claim(manager, stack, "grp:slot=0", "other")
        message, root = str(excinfo.value), manager.get_product_root(product)
        printed = render(excinfo.value)
        clear = f"firecube chunks claims clear --target {root} --domain {domain}"
        assert f"{clear} --force" in printed
        assert message.startswith(f"Write-domain claim conflict for {domain}")
        assert "run-r" in message and "started" in message
        assert "which releases the claims it alone owns" in message
        assert "ChunkManager.clear_claim" in message and "firecube chunks" not in message
        run_hint(printed, "firecube chunks claims clear", "--yes-i-really-mean-it")
        assert manager.held_claims(product=product) == ()


def test_maintenance_refusal_resolves_a_shared_owner_once(temp_workspace):
    product, fs = "test_product", CountingFilesystem(make_counting_local_fs(temp_workspace)[1])
    binding = make_test_binding(temp_workspace, product=product)
    manager = ChunkManager(binding=binding, workspace=temp_workspace, filesystem=fs)
    with closing(manager), ExitStack() as stack:
        _record_started_run(manager, product=product, run_id="run-r")
        for k in range(10):
            _claim(manager, stack, f"grp:slot={k}", "run-r:grp")
        claims, ls_calls, unnamed = manager.held_claims(product=product), [], []
        for batch in (claims, claims[:1]):
            fs.reset()
            message = maintenance_refusal_message(
                manager=manager, product=product, operation="scrub", detail="busy", claims=batch
            )
            ls_calls.append(fs.counts["ls"])
            unnamed += [c.domain for c in batch if f"--domain {c.domain}" not in render(message)]
        assert unnamed == []
        assert ls_calls[0] == ls_calls[1], f"owner resolved once per claim: {ls_calls}"


@pytest.mark.contract
def test_abandon_refuses_when_claims_cannot_be_listed(temp_workspace):
    class _Unlistable(CountingFilesystem):
        broken = False

        def ls(self, uri, detail=False, refresh=False):
            if self.broken and uri.path.endswith("/claims"):
                raise PermissionError("claims directory not listable")
            return super().ls(uri, detail=detail, refresh=refresh)

    product, fs = "test_product", _Unlistable(make_counting_local_fs(temp_workspace)[1])
    binding = make_test_binding(temp_workspace, product=product)
    manager = ChunkManager(binding=binding, workspace=temp_workspace, filesystem=fs)
    with closing(manager), ExitStack() as stack:
        _record_started_run(manager, product=product, run_id="run-r")
        _claim(manager, stack, "grp:slot=0", "run-r:grp:slot=0")
        fs.broken = True  # the first write of an unstamped store lists claims, so break after it
        with pytest.raises(ManifestError, match=r"(?s)run-r.*again") as excinfo:
            manager.abandon_run(product=product, run_id="run-r", reason="killed writer")
        assert excinfo.value.context.product_uri == manager.get_product_root(product)
        assert excinfo.value.context.run_id == "run-r"
        (abandon,) = excinfo.value.recovery
        assert (abandon.name, abandon.arguments["run_id"]) == ("abandon_run", "run-r")
        assert [run.status for run in manager.list_runs(product=product)] == ["abandoned"]
        fs.broken = False
        assert [c.owner_id for c in manager.held_claims(product=product)] == ["run-r:grp:slot=0"]


def test_repro_stale_snapshot_warning_names_only_options_snapshots_rebuild_has_p23fix_e2(
    temp_workspace, monkeypatch, caplog
):
    with closing(_chunk_manager(temp_workspace)) as manager:
        _record_completed_span_run(manager, product="p", run_id="run-1", group="g", batch_id="b")
        manager.write_checkpoint("p")
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now + 2 * 86400)

    with closing(_chunk_manager(temp_workspace)) as manager, caplog.at_level(logging.WARNING):
        manager.list_spans(product="p", chunk_type="span")

    command = cli.commands["chunks"].commands["compact"].commands["rebuild"]  # type: ignore[attr-defined]
    known = {opt for param in command.params for opt in param.opts} | {"--help"}
    printed = set(re.findall(r"--[a-z][\w-]*", caplog.text))
    assert "hours old" in caplog.text and printed <= known, (caplog.text, printed - known)


def test_checkpoint_replaces_compact_cache_and_questions_still_answer_p23fix_e2(temp_workspace):
    product = "test_product"
    with closing(_chunk_manager(temp_workspace)) as manager:
        _record_completed_span_run(
            manager, product=product, run_id="run-1", group="F024", batch_id="b1"
        )

        manager.write_checkpoint(product)

        assert manager.has_runs(product=product)
        assert [s.key for s in manager.list_spans(product=product)] == ["span_run-1_b1_F024"]
        assert not (temp_workspace / product / ".firecube" / "compact").exists()


def test_symptom_p23_rename_old_names_are_gone_p23fix_c3():
    gone = (
        "list_chunks",
        "list_stale_runs",
        "list_stale_claims",
        "list_claims",
        "get_resolved_index",
        "read_run_journal",
        "latest_run_producer",
        "scan_runs",
        "list_run_journals",
    )
    left = [f"ChunkManager.{name}" for name in gone if hasattr(ChunkManager, name)]
    left += [
        f"firecube.core.controlplane.{name}"
        for name in (*gone, "ChunkInfo")
        if hasattr(controlplane_package, name)
    ]
    left += ["controlplane.types.ChunkInfo"] if hasattr(controlplane_types, "ChunkInfo") else []
    left += (
        ["missing controlplane.SpanInfo"] if not hasattr(controlplane_package, "SpanInfo") else []
    )
    if "non_terminal" in inspect.signature(ChunkManager.list_runs).parameters:
        left.append("ChunkManager.list_runs(non_terminal=...)")
    version = inspect.signature(ChunkManager.read_release).parameters["version"]
    if version.default is not inspect.Parameter.empty:
        left.append("ChunkManager.read_release(version=None)")

    assert left == []


# One history, built once, behind every question method of the facade. Each case computes the
# expected answer from the collections that scan the whole history (list_chunks, list_runs,
# list_claims and the like), so a question method that answers differently from the filter of
# that collection fails. A case id names the node whose code makes it pass; a `spaninfo` case
# needs SpanInfo or half-open slot ranges.

HISTORY_PRODUCT = "history.zarr"


def _record_history_run(
    manager: ChunkManager,
    root: Path,
    *,
    run_id: str,
    group: str,
    ranges: list[list[int]],
    plugin: str,
    window: tuple[str, str],
    terminal: str | None = "complete",
    producer: dict[str, Any] | None = None,
    replaces: list[str] | None = None,
) -> None:
    product = HISTORY_PRODUCT
    time_min, time_max = (f"{day}T00:00:00" for day in window)
    meta = {"plugin": plugin} | ({"producer": producer} if producer else {})
    manager.record_run_started(
        product=product,
        run_id=run_id,
        output_path=str(root / product),
        output_format="zarr",
        size=0,
        meta=meta,
    )
    if replaces:
        manager.record_run_started_with_replacement(
            product=product, run_id=run_id, replaces=replaces
        )
    manager.record_span(
        product=product,
        run_id=run_id,
        batch_id="b1",
        group=group,
        status="active",
        coverage=SpanCoverage(
            group=group,
            arrays=[f"{group}/v"],
            time_index_ranges=ranges,
            time_min=time_min,
            time_max=time_max,
        ),
        meta={"plugin": plugin, "group": group, "time_min": time_min, "time_max": time_max},
    )
    if replaces:
        manager.record_replacement_committed(
            product=product, run_id=run_id, replacing_run_id=run_id, replaced_span_keys=replaces
        )
    if terminal:
        manager.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=str(root / product),
            output_format="zarr",
            size=1,
            meta={"plugin": plugin},
            status=terminal,
            error="boom" if terminal == "failed" else None,
        )


@pytest.fixture(scope="module")
def question_history(tmp_path_factory):
    """Two groups, a force_reingest, a span delete, failed, abandoned, started and stale runs.

    Stored slots: g1 holds 0-4 (written twice, the second write replaces the first), 10-14
    (deleted) and 20-24; g2 holds 5-9. It also holds a coherent snapshot, a pinned release,
    one released claim, two held claims and one stale claim.
    """
    root = tmp_path_factory.mktemp("question_history")
    (root / "workspace").mkdir()
    product = HISTORY_PRODUCT
    binding = make_test_binding(root, product=product)
    manager = ChunkManager(binding=binding, workspace=root / "workspace")
    domains = {
        name: WriteDomain(product=product, category="zarr_region", name=name)
        for name in ("g1:slot=0", "g2:slot=0", "g2:slot=1")
    }
    with closing(manager), ExitStack() as stack:
        for run_id, group, ranges, plugin, window, replaces in (
            ("run-a1", "g1", [[0, 4]], "plugA", ("2024-01-01", "2024-01-05"), None),
            ("run-a2", "g2", [[5, 9]], "plugB", ("2024-01-06", "2024-01-10"), None),
            ("run-a3", "g1", [[10, 14]], "plugC", ("2024-01-11", "2024-01-15"), None),
            ("run-a4", "g1", [[20, 24]], "plugA", ("2024-01-21", "2024-01-25"), None),
            ("run-fr", "g1", [[0, 4]], "plugA", ("2024-01-01", "2024-01-05"), ["span_run-a1_b1_g1"]),
        ):  # fmt: skip
            _record_history_run(
                manager, root, run_id=run_id, group=group, ranges=ranges, plugin=plugin,
                window=window, replaces=replaces,
            )  # fmt: skip
            if run_id == "run-fr":
                plan = manager.create_deletion_plan(
                    product=product,
                    chunk_type="span",
                    filter_fn=lambda c: (c.meta or {})["run_id"] == "run-a3",
                )
                manager.execute_deletion(plan, delete_storage=False, delete_manifest=True)
        _record_history_run(
            manager, root, run_id="run-failed", group="g2", ranges=[[30, 34]], plugin="plugD",
            window=("2024-02-01", "2024-02-05"), terminal="failed",
            producer={"plugin": {"name": "plugD"}},
        )  # fmt: skip
        _record_history_run(
            manager, root, run_id="run-abandon", group="g2", ranges=[[40, 44]], plugin="plugD",
            window=("2024-03-01", "2024-03-05"), terminal=None,
        )  # fmt: skip
        manager.abandon_run(product=product, run_id="run-abandon", reason="history fixture")
        _kill_writer(root, "run-abandon")
        manager.abandon_stale_runs(product=product, reason="history fixture", dry_run=False)
        _record_started_run(manager, product=product, run_id="run-live")
        with patch.object(AttemptHeartbeat, "start"):  # a writer that never beats again
            _record_started_run(manager, product=product, run_id="run-stale")
        _kill_writer(root, "run-stale")
        manager.write_run_journal(product, "run-live", b"{}")

        for name in ("g1:slot=0", "g2:slot=0"):
            owner = f"run-live:{name}"
            stack.enter_context(
                manager.acquire_claim(product=product, domain=domains[name], owner_id=owner)
            )
        released = domains["g2:slot=1"]
        with manager.acquire_claim(product=product, domain=released, owner_id="run-done:g2"):
            pass
        ghost = WriteDomain(product=product, category="zarr_append", name="old")
        now = time.time()
        (root / product / ".firecube" / "claims" / ghost.claim_name).write_text(
            json.dumps(
                {
                    "product": product, "domain": ghost.identifier, "owner_id": "ghost",
                    "claim_path": "ghost", "acquired_at": now - 900,
                    "last_heartbeat_at": now - 900, "heartbeat_interval_s": 30,
                    "stale_threshold_s": 120,
                }
            ),
            encoding="utf-8",
        )  # fmt: skip

        with manager.acquire_claim(
            product=product, domain=exclusive_maintenance_domain(product), owner_id="release-run"
        ):
            snapshot = manager.take_snapshot(
                product, run_id="release-run", trigger="history fixture",
                consistency="coherent", inventory=True,
            )  # fmt: skip
            manager.create_release(
                product,
                StoredRelease(
                    version="v1", created_at=time.time(), kind="pinned",
                    snapshot=snapshot.snapshot_id, inventory=str(snapshot.inventory),
                    artifact=None, metadata_revisions=(), note=None, created_by_run="release-run",
                ),
            )  # fmt: skip
            manager.publish_current_release(product, "v1", run_id="release-run")
        yield SimpleNamespace(
            manager=manager,
            product=product,
            root=root,
            held_domain=domains["g1:slot=0"].identifier,
            released_domain=domains["g2:slot=1"].identifier,
        )


_QUESTION_CASES: dict[str, Callable[[Any], tuple[Any, Any]]] = {}


def _case(case_id: str):
    def register(ask):
        _QUESTION_CASES[case_id] = ask
        return ask

    return register


def _run_view(runs: Iterable[Any]) -> list[tuple[str, str, bool]]:
    return sorted((run.run_id, run.status, run.stale) for run in runs)


def _claim_view(claims: Iterable[Any]) -> list[tuple[str, str, bool]]:
    return sorted((claim.domain, claim.owner_id, claim.stale) for claim in claims)


def _span_keys(spans: Iterable[Any]) -> list[str]:
    return sorted(span.key for span in spans)


def _slot_view(spans: Iterable[Any]) -> list[tuple[str, tuple[tuple[int, int], ...]]]:
    """Return each span's key with its half-open `slot_ranges`, as a facade must report them."""
    return sorted((span.key, tuple(tuple(r) for r in span.slot_ranges)) for span in spans)


def _stored_slot_view(chunks: Iterable[Any]) -> list[tuple[str, tuple[tuple[int, int], ...]]]:
    """Return each stored span's key with its inclusive stored ranges made half-open."""
    return sorted(
        (c.key, tuple((s, e + 1) for s, e in c.record["span"]["time_index_ranges"])) for c in chunks
    )


@_case("symptom_p23_q_unfinished_runs_p23fix_c1")
def _ask_unfinished_runs(h):
    _runs, unreadable = h.manager._scan_runs(product=h.product)
    unfinished = [r for r in h.manager.list_runs(product=h.product) if not r.is_terminal]
    assert {r.run_id for r in unfinished} == {"run-live", "run-stale"}
    answer = h.manager.unfinished_runs(product=h.product)
    assert type(answer).__name__ == "UnfinishedRuns", type(answer)
    return (_run_view(answer.runs), tuple(answer.unreadable)), (
        _run_view(unfinished),
        tuple(unreadable),
    )


@_case("symptom_p23_q_stale_runs_p23fix_c1")
def _ask_stale_runs(h):
    expected = [r for r in h.manager.list_runs(product=h.product) if r.stale]
    assert [r.run_id for r in expected] == ["run-stale"]
    return _run_view(h.manager.stale_runs(product=h.product)), _run_view(expected)


@_case("symptom_p23_q_has_runs_p23fix_c1")
def _ask_has_runs(h):
    return h.manager.has_runs(product=h.product), True


@_case("symptom_p23_q_has_runs_empty_product_p23fix_c1")
def _ask_has_runs_empty_product(h):
    empty = "never-written.zarr"
    expected = bool(h.manager.list_runs(product=empty))
    return h.manager.has_runs(product=empty), expected


def _old_latest_run_producer(manager: ChunkManager, product: str):
    """The scan the removed `latest_run_producer` made, kept as the independent expected side."""
    from firecube.core.controlplane import releases

    entries = [
        {**entry, "run_id": info.run_id, "started_at": info.started_at}
        for info, entry in manager._run_entries(product)
    ]
    return releases.latest_producer(
        entries, lambda entry: manager.repo._read_run_events(product, dict(entry))
    )


@_case("symptom_p23_q_latest_producer_names_latest_started_run_of_any_status_p23fix_c1")
def _ask_latest_producer(h):
    found = _old_latest_run_producer(h.manager, h.product)
    assert found is not None
    run_id, producer = found
    assert run_id == "run-failed"
    return h.manager.latest_producer(product=h.product).plugin, producer["plugin"]["name"]


@_case("symptom_p23_q_latest_producer_none_without_producer_p23fix_c1")
def _ask_latest_producer_none(h):
    empty = "never-written.zarr"
    expected = _old_latest_run_producer(h.manager, empty)
    return h.manager.latest_producer(product=empty), expected


def _ask_has_active_spans(plugin: str | None, truth: bool):
    def ask(h):
        meta = None if plugin is None else {"plugin": plugin}
        expected = bool(h.manager.repo.list_chunks(product=h.product, chunk_type="span", meta=meta))
        assert expected is truth
        return h.manager.has_active_spans(product=h.product, plugin=plugin), expected

    return ask


for _plugin, _truth in (
    (None, True),
    ("plugA", True),
    ("plugC", False),  # its only span was deleted
    ("plugD", False),  # its spans belong to a failed and an abandoned run
    ("nobody", False),
):
    _QUESTION_CASES[f"symptom_p23_q_has_active_spans_{_plugin}_p23fix_c1"] = _ask_has_active_spans(
        _plugin, _truth
    )


# The half-open slot ranges of every current span of the history, written out by hand from the
# stored inclusive ranges: stored slots 5 to 9 are [5, 10).
_STORED_SLOTS = {
    "span_run-a2_b1_g2": ((5, 10),),
    "span_run-fr_b1_g1": ((0, 5),),
    "span_run-a4_b1_g1": ((20, 25),),
}


def _ask_spans_overlapping(group: str, start: int, end: int, literal: list[str] | None = None):
    def ask(h):
        scanned = h.manager.repo.list_chunks(
            product=h.product, chunk_type="span", meta={"group": group}
        )
        hit = [
            c
            for c in scanned
            if any(s < end and e + 1 > start for s, e in c.record["span"]["time_index_ranges"])
        ]
        derived = _stored_slot_view(hit)
        assert literal is None or [key for key, _ranges in derived] == literal
        assert all(_STORED_SLOTS[key] == ranges for key, ranges in derived)
        answer = h.manager.spans_overlapping(product=h.product, group=group, start=start, end=end)
        # keys first, so a wrong selection reads as one; then the half-open slot ranges
        assert _span_keys(answer) == [key for key, _ranges in derived]
        return _slot_view(answer), derived

    return ask


for _group, _start, _end, _literal in (
    ("g2", 9, 10, ["span_run-a2_b1_g2"]),  # stored slots 5 to 9 inclusive reach [9, 10)
    ("g2", 10, 11, []),  # and stop before [10, 11)
    ("g2", 5, 6, ["span_run-a2_b1_g2"]),
    ("g2", 0, 5, []),
    ("g1", 4, 5, ["span_run-fr_b1_g1"]),
    ("g1", 5, 20, []),  # slots 10-14 were deleted
    ("g1", 0, 100, None),
):
    _case_id = f"symptom_p23_q_spans_overlapping_spaninfo_{_group}_{_start}_{_end}_p23fix_c3"
    _QUESTION_CASES[_case_id] = _ask_spans_overlapping(_group, _start, _end, _literal)


def _ask_spans_of_run(run_id: str):
    def ask(h):
        expected = [
            c.key
            for c in h.manager.repo.list_chunks(product=h.product, chunk_type="span")
            if (c.meta or {})["run_id"] == run_id
        ]
        answer = h.manager.spans_of_run(product=h.product, run_id=run_id)
        return _span_keys(answer), sorted(expected)

    return ask


for _run_id in ("run-a2", "run-fr", "no-such-run"):
    _QUESTION_CASES[f"symptom_p23_q_spans_of_run_{_run_id}_p23fix_c1"] = _ask_spans_of_run(_run_id)


def _stored_coverage(h, group: str | None) -> dict[str, tuple[tuple[int, int], ...]]:
    ranges: dict[str, list[tuple[int, int]]] = {}
    for chunk in h.manager.repo.list_chunks(product=h.product, chunk_type="span"):
        group_name = (chunk.meta or {})["group"]
        if group in (None, group_name):
            ranges.setdefault(group_name, []).extend(
                (s, e + 1) for s, e in chunk.record["span"]["time_index_ranges"]
            )
    return {name: tuple(sorted(found)) for name, found in ranges.items()}


@_case("symptom_p23_q_slot_coverage_spaninfo_all_groups_p23fix_c3")
def _ask_slot_coverage_all(h):
    expected = _stored_coverage(h, None)
    assert expected == {"g1": ((0, 5), (20, 25)), "g2": ((5, 10),)}
    answer = h.manager.slot_coverage(product=h.product)
    return {g: tuple(tuple(r) for r in found) for g, found in answer.items()}, expected


@_case("symptom_p23_q_slot_coverage_spaninfo_one_group_p23fix_c3")
def _ask_slot_coverage_one(h):
    expected = _stored_coverage(h, "g2")
    assert expected == {"g2": ((5, 10),)}
    answer = h.manager.slot_coverage(product=h.product, group="g2")
    return {g: tuple(tuple(r) for r in found) for g, found in answer.items()}, expected


def _ask_list_spans(**filters):
    def ask(h):
        meta = {k: filters[k] for k in ("group", "plugin", "run_id") if k in filters}
        expected = h.manager.repo.list_chunks(
            product=h.product,
            chunk_type="span",
            meta=meta or None,
            time_overlaps=filters.get("time_overlaps"),
        )
        assert expected
        answer = h.manager.list_spans(product=h.product, **filters)
        return (type(answer), _span_keys(answer)), (tuple, _span_keys(expected))

    return ask


for _name, _filters in (
    ("all", {}),
    ("group", {"group": "g1"}),
    ("plugin", {"plugin": "plugA"}),
    ("run_id", {"run_id": "run-a4"}),
    ("time_overlaps", {"time_overlaps": ("2024-01-01T00:00:00", "2024-01-12T00:00:00")}),
):
    _QUESTION_CASES[f"symptom_p23_q_list_spans_{_name}_p23fix_c1"] = _ask_list_spans(**_filters)


@_case("symptom_p23_q_list_spans_spaninfo_slot_ranges_are_half_open_p23fix_c3")
def _ask_list_spans_slot_ranges(h):
    expected = _stored_slot_view(h.manager.repo.list_chunks(product=h.product, chunk_type="span"))
    assert dict(expected) == _STORED_SLOTS
    return _slot_view(h.manager.list_spans(product=h.product)), expected


@_case("symptom_p23_q_spans_of_run_spaninfo_slot_ranges_are_half_open_p23fix_c3")
def _ask_spans_of_run_slot_ranges(h):
    stored = h.manager.repo.list_chunks(
        product=h.product, chunk_type="span", meta={"run_id": "run-a2"}
    )
    expected = _stored_slot_view(stored)
    assert expected == [("span_run-a2_b1_g2", ((5, 10),))]
    return _slot_view(h.manager.spans_of_run(product=h.product, run_id="run-a2")), expected


@_case("symptom_p23_q_latest_journaled_run_none_without_such_journal_p23fix_c1")
def _ask_latest_journaled_run(h):
    return h.manager.latest_journaled_run(product=h.product, kind="archive"), None


@_case("symptom_p23_q_latest_key_writes_none_without_restore_journal_p23fix_c1")
def _ask_latest_key_writes(h):
    answer = h.manager.latest_key_writes(product=h.product, keys=("zarr.json",))
    return any(dict(answer).values()), False


@_case("symptom_p23_q_latest_pin_names_the_pinned_release_p23fix_c1")
def _ask_latest_pin(h):
    pinned = [r for r in h.manager.list_releases(h.product) if r.kind == "pinned"]
    assert [r.version for r in pinned] == ["v1"]
    pin = h.manager.latest_pin(product=h.product)
    return (pin.version, pin.snapshot, pin.inventory), (
        pinned[-1].version,
        pinned[-1].snapshot,
        pinned[-1].inventory,
    )


@_case("symptom_p23_q_latest_pin_none_without_release_p23fix_c1")
def _ask_latest_pin_none(h):
    empty = "never-written.zarr"
    expected = (h.manager.list_releases(empty) or [None])[-1]
    return h.manager.latest_pin(product=empty), expected


@_case("symptom_p23_q_owner_of_inventory_none_for_unknown_inventory_p23fix_c1")
def _ask_owner_of_inventory(h):
    return h.manager.owner_of_inventory(product=h.product, inventory_id="0" * 64), None


@_case("symptom_p23_q_held_claims_p23fix_c1")
def _ask_held_claims(h):
    expected = h.manager.repo.list_claims(product=h.product)
    assert len(expected) == 3
    return _claim_view(h.manager.held_claims(product=h.product)), _claim_view(expected)


@_case("symptom_p23_q_stale_claims_p23fix_c1")
def _ask_stale_claims(h):
    expected = [c for c in h.manager.repo.list_claims(product=h.product) if c.stale]
    assert [c.owner_id for c in expected] == ["ghost"]
    return _claim_view(h.manager.stale_claims(product=h.product)), _claim_view(expected)


def _ask_find_claim(which: str):
    def ask(h):
        domain = {
            "held": h.held_domain,
            "released": h.released_domain,
            "unknown": f"{h.product}:zarr_region:no-such-claim",
        }[which]
        held = [c for c in h.manager.repo.list_claims(product=h.product) if c.domain == domain]
        found = h.manager.find_claim(product=h.product, domain_id=domain)
        return _claim_view([] if found is None else [found]), _claim_view(held)

    return ask


for _which in ("held", "released", "unknown"):
    _QUESTION_CASES[f"symptom_p23_q_find_claim_{_which}_p23fix_c1"] = _ask_find_claim(_which)


@_case("symptom_p23_q_find_index_record_p23fix_c1")
def _ask_find_index_record(h):
    # read from the stored file by path, as the removed get_resolved_index did, not by the method
    stored = h.root / HISTORY_PRODUCT / ".firecube" / INDEX_DIRNAME / INDEX_CURRENT_FILENAME
    expected = ResolvedIndexRecord.from_json_bytes(stored.read_bytes()) if stored.exists() else None
    return h.manager.find_index_record(product=h.product), expected


@_case("symptom_p23_q_find_run_journal_present_p23fix_c1")
def _ask_find_run_journal_present(h):
    # read from the stored file by path, as the removed read_run_journal did, not by the method
    stored = h.root / HISTORY_PRODUCT / ".firecube" / "runs" / "run-live" / "plan.json"
    expected = stored.read_bytes() if stored.exists() else None
    assert expected == b"{}"
    return h.manager.find_run_journal(product=h.product, run_id="run-live"), expected


@_case("symptom_p23_q_find_run_journal_absent_p23fix_c1")
def _ask_find_run_journal_absent(h):
    return h.manager.find_run_journal(product=h.product, run_id="run-a2"), None


@_case("guard_p23_q_read_release_by_version_p23fix_c1")
def _ask_read_release(h):
    expected = [r for r in h.manager.list_releases(h.product) if r.version == "v1"]
    answer = h.manager.read_release(product=h.product, version="v1")
    return (answer.version, answer.snapshot), (expected[0].version, expected[0].snapshot)


@_case("guard_p23_q_current_release_p23fix_c1")
def _ask_current_release(h):
    expected = [r for r in h.manager.list_releases(h.product) if r.version == "v1"]
    answer = h.manager.current_release(product=h.product)
    return (answer.version, answer.snapshot), (expected[0].version, expected[0].snapshot)


@pytest.mark.parametrize("ask", _QUESTION_CASES.values(), ids=_QUESTION_CASES.keys())
def test_question_method_answers_as_the_filter_of_the_scanned_history(question_history, ask):
    answer, expected = ask(question_history)

    assert answer == expected


def test_list_spans_include_replaced_keeps_the_deleted_span_marked_replaced_p23fix_c1(
    question_history,
):
    h = question_history
    spans = {s.key: s for s in h.manager.list_spans(product=h.product, include_replaced=True)}
    current = _span_keys(h.manager.list_spans(product=h.product))

    assert spans["span_run-a3_b1_g1"].status == "replaced"
    assert set(current) <= set(spans)


# Journal questions: histories are built with the recording functions and the journal shape the
# maintenance code writes, each run started at a chosen time.

REVISION_RUN = "zarr-metadata-revision-"
RESTORE_RUN = "snapshot-restore-"


@pytest.fixture
def journals(tmp_path, monkeypatch):
    product = "p.zarr"
    (tmp_path / "ws").mkdir()
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, product=product), workspace=tmp_path / "ws"
    )

    def record(run_id: str, status: str | None, at: float, journal: bytes | None) -> None:
        base = {
            "product": product,
            "run_id": run_id,
            "output_path": "x",
            "output_format": "zarr",
            "size": 0,
            "meta": {},
        }
        with monkeypatch.context() as patched:
            patched.setattr(time, "time", lambda: at)
            manager.record_run_started(**base)
            if journal is not None:
                manager.write_run_journal(product, run_id, journal)
            if status is not None:
                manager.record_run_terminal(
                    **base, status=status, error="boom" if status == "failed" else None
                )

    with closing(manager):
        yield SimpleNamespace(manager=manager, product=product, record=record, root=tmp_path)


def _key_journal(field: str, entries: Iterable[tuple[str, str, str]]) -> bytes:
    return canonical_json_bytes(
        {
            "schema_version": "v1",
            field: [{"node_path": n, "key": k, "digest": d} for n, k, d in entries],
        }
    )


def _rechunk_journal(run_id: str, resumed_from: str | None) -> bytes:
    journal = rechunk_journal._Journal(
        run_id=run_id, resumed_from=resumed_from, source_uri="file:///s", source_label="s",
        source_format=3, release="", snapshot="snap", guarantee="inventory", inventory="inv",
        target_uri="file:///t", target_label="p.zarr", layout={}, layout_digest="ld", plan={},
        workers=1, memory_budget=1, scratch_uri="file:///scratch",
        documents=(_Document(path="zarr.json", digest="sha256:" + "0" * 64),),
    )  # fmt: skip
    return canonical_json_bytes(journal.payload())


def _title_history(j, later: str | None) -> None:
    j.record(
        f"{REVISION_RUN}good",
        "complete",
        100.0,
        _key_journal("changed_keys", [("", "title", "d1")]),
    )
    j.record(
        f"{RESTORE_RUN}ok", "complete", 200.0, _key_journal("rewritten_keys", [("", "title", "d2")])
    )
    j.record(
        f"{RESTORE_RUN}later", later, 300.0, _key_journal("rewritten_keys", [("", "title", "d1")])
    )


@pytest.mark.parametrize("later", ["failed", "abandoned", None])
def test_latest_key_writes_keeps_the_completed_restore_over_a_later_unfinished_one_p23fix_c1(
    journals, later
):
    _title_history(journals, later)
    revision: Any = (
        JournaledRun(f"{REVISION_RUN}good", 100.0, RunState.COMPLETE),
        SimpleNamespace(changed_keys=(("", "title", "d1"),)),
    )

    winner = journals.manager.latest_key_writes(product=journals.product, keys=[("", "title")])
    undone = revision_history.undone_revisions(journals.manager, journals.product, [revision])

    assert winner == {("", "title"): KeyWrite(f"{RESTORE_RUN}ok", 200.0, "d2", True)}
    assert (winner[("", "title")].restore and winner[("", "title")].digest != "d1") == bool(undone)


@pytest.mark.parametrize(
    ("later", "expected"),
    [("failed", {("", "title"): "d1"}), ("abandoned", {("", "title"): "d1"}), (None, {})],
)
def test_interrupted_restore_writes_names_only_a_failed_or_abandoned_restore_p23fix_c1(
    journals, later, expected
):
    _title_history(journals, later)

    assert journals.manager.interrupted_restore_writes(product=journals.product) == expected


def test_latest_key_writes_keeps_a_root_key_with_a_slash_apart_from_a_node_key_p23fix_c1(journals):
    revision = _key_journal("changed_keys", [("", "a/b", "dx"), ("a", "b", "dy")])
    journals.record(f"{REVISION_RUN}r", "complete", 100.0, revision)
    journals.record(
        f"{RESTORE_RUN}s", "complete", 200.0, _key_journal("rewritten_keys", [("a", "b", "dz")])
    )

    writes = journals.manager.latest_key_writes(product=journals.product, keys=["a/b", ("a", "b")])

    assert writes == {
        ("", "a/b"): KeyWrite(f"{REVISION_RUN}r", 100.0, "dx", False),
        ("a", "b"): KeyWrite(f"{RESTORE_RUN}s", 200.0, "dz", True),
    }


def test_latest_journaled_run_picks_the_resumed_run_even_when_it_started_earlier_p23fix_c1(
    journals,
):
    journals.record(
        "rechunk-origin", "failed", 2000000000.0, _rechunk_journal("rechunk-origin", None)
    )
    journals.record(
        "rechunk-resume",
        "complete",
        1999999999.0,
        _rechunk_journal("rechunk-resume", "rechunk-origin"),
    )

    latest = journals.manager.latest_journaled_run(
        product=journals.product, kind=rechunk_journal.RECHUNK_RUN_PREFIX
    )

    assert latest is not None
    assert latest.run_id == "rechunk-resume"
    assert (
        latest.run_id == rechunk_journal._history(journals.manager, journals.product)[-1][0].run_id
    )


def test_latest_journaled_run_returns_a_journal_whose_start_was_never_recorded_p23fix_c1(journals):
    journals.manager.write_run_journal(
        journals.product, "rechunk-unrecorded", _rechunk_journal("rechunk-unrecorded", None)
    )

    latest = journals.manager.latest_journaled_run(
        product=journals.product, kind=rechunk_journal.RECHUNK_RUN_PREFIX
    )

    assert latest is not None
    assert (latest.run_id, latest.run) == ("rechunk-unrecorded", None)


def test_latest_journaled_run_refuses_an_unreadable_run_that_holds_no_journal_p23fix_c1(journals):
    journals.record("rechunk-broken", None, 100.0, None)
    record = journals.root / journals.product / ".firecube" / "runs" / "rechunk-broken" / "run.json"
    record.chmod(0)
    assert not os.access(record, os.R_OK), (
        "the record must be unreadable, which a root user defeats"
    )

    with pytest.raises(JournaledRunsUnreadableError):
        journals.manager.latest_journaled_run(
            product=journals.product, kind=rechunk_journal.RECHUNK_RUN_PREFIX
        )


def test_owner_of_inventory_ignores_a_failed_archive_whose_journal_does_not_parse_p23fix_c1(
    journals,
):
    good = canonical_json_bytes({"kind": "archive-create", "inventory": "inv1", "snapshot": "s1"})
    journals.record("archive-create-good", "complete", 100.0, good)
    journals.record("archive-create-failed", "failed", 200.0, b"not json")

    owner = journals.manager.owner_of_inventory(product=journals.product, inventory_id="inv1")

    assert owner == "archive-create-good"


@pytest.mark.parametrize(
    ("status", "ask"),
    [
        ("complete", lambda j: j.manager.latest_key_writes(product=j.product, keys=["t"])),
        ("failed", lambda j: j.manager.interrupted_restore_writes(product=j.product)),
    ],
    ids=["latest_key_writes", "interrupted_restore_writes"],
)
def test_a_malformed_rewritten_keys_entry_raises_instead_of_reading_as_a_missing_write_p23fix_c1(
    journals, status, ask
):
    malformed = canonical_json_bytes(
        {"schema_version": "v1", "rewritten_keys": [{"node_path": "", "key": "t"}]}
    )
    journals.record(f"{RESTORE_RUN}bad", status, 100.0, malformed)

    with pytest.raises(RunJournalUnreadableError):
        ask(journals)
