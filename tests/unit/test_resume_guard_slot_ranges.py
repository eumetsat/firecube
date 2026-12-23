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

import json
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from firecube.cli._errors import render
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.types import RunInfo, UnfinishedRuns
from firecube.ingestor.errors import RangeOverlapError, ResumeConflictError
from firecube.ingestor.runtime.resume_guard import ResumeGuard
from tests.helpers.storage import make_test_binding


def _make_ctx(*, force_reingest: bool = False, **options):
    ctx = MagicMock()
    ctx.force_reingest = force_reingest
    ctx.option.side_effect = lambda name, default=None: options.get(name, default)
    return ctx


def _make_run(
    run_id: str = "run-123",
    *,
    slot_range: tuple[int, int] | None = None,
    stale: bool = False,
) -> RunInfo:
    now = time.time()
    return RunInfo(
        product="P",
        run_id=run_id,
        status="running",
        run_dir=f"/tmp/{run_id}",
        run_uri=f"file:///tmp/{run_id}",
        started_at=now,
        updated_at=0.0 if stale else now,
        completed_at=None,
        events=1,
        parts=1,
        stale_threshold_s=3600,
        slot_range=slot_range,
    )


def _make_guard(chunk_manager: MagicMock) -> ResumeGuard:
    return ResumeGuard(
        plugin_name="test_product",
        chunk_manager=chunk_manager,
        log=MagicMock(),
        slice_meta_keys=(),
    )


def _make_chunk_manager(runs: list[RunInfo]) -> MagicMock:
    chunk_manager = MagicMock()
    chunk_manager.unfinished_runs.return_value = UnfinishedRuns(runs=tuple(runs), unreadable=())
    chunk_manager.list_spans.return_value = []
    return chunk_manager


@pytest.mark.unit
@pytest.mark.parametrize(
    ("runs", "slot_range"),
    [
        pytest.param([], (0, 100), id="no_active_runs_allows"),
        pytest.param([_make_run(slot_range=(0, 100))], (100, 200), id="disjoint_ranges_allowed"),
        pytest.param(
            [_make_run(slot_range=None, stale=True)], (0, 100), id="stale_non_range_allows_range"
        ),
        pytest.param([_make_run(slot_range=(0, 1))], (1, 2), id="single_slot_adjacent_ranges"),
    ],
)
def test_range_invocation_allowed(runs: list[RunInfo], slot_range: tuple[int, int]) -> None:
    chunk_manager = _make_chunk_manager(runs)
    guard = _make_guard(chunk_manager)

    guard.enforce(ctx=_make_ctx(), product="P", slot_range=slot_range, slot_group=None)

    chunk_manager.list_spans.assert_called_once()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("run_range", "requested", "error", "match"),
    [
        pytest.param(
            (0, 100), (0, 100), ResumeConflictError, "same slot_range", id="same_range_no_resume"
        ),
        pytest.param(
            (0, 100), (50, 150), RangeOverlapError, "overlaps", id="overlapping_different_range"
        ),
        pytest.param(None, (0, 100), ResumeConflictError, "Non-range run", id="non_range_active"),
    ],
)
def test_range_invocation_blocked(
    run_range: tuple[int, int] | None,
    requested: tuple[int, int],
    error: type[Exception],
    match: str,
) -> None:
    chunk_manager = _make_chunk_manager([_make_run(slot_range=run_range)])
    guard = _make_guard(chunk_manager)

    with pytest.raises(error, match=match):
        guard.enforce(ctx=_make_ctx(), product="P", slot_range=requested, slot_group=None)

    chunk_manager.list_spans.assert_not_called()


@pytest.mark.unit
def test_same_range_with_resume_is_refused_beside_a_live_run():
    """A live run on the same range blocks a resume_existing run; no span is read."""
    chunk_manager = _make_chunk_manager([_make_run(slot_range=(0, 100))])
    guard = _make_guard(chunk_manager)

    with pytest.raises(ResumeConflictError, match="run-123"):
        guard.enforce(
            ctx=_make_ctx(resume_existing=True), product="P", slot_range=(0, 100), slot_group=None
        )

    chunk_manager.list_spans.assert_not_called()


@pytest.mark.unit
def test_same_range_with_force_reingest_is_refused_beside_a_live_run():
    """force_reingest asks the unfinished-run question, and a live run on its range refuses it."""
    chunk_manager = _make_chunk_manager([_make_run(slot_range=(0, 100))])
    guard = _make_guard(chunk_manager)

    with pytest.raises(ResumeConflictError, match="run-123"):
        guard.enforce(
            ctx=_make_ctx(force_reingest=True), product="P", slot_range=(0, 100), slot_group=None
        )

    chunk_manager.unfinished_runs.assert_called_once()
    chunk_manager.list_spans.assert_not_called()


@pytest.mark.unit
def test_resume_existing_same_range_is_refused_beside_a_live_run_and_admitted_once_its_marker_is_stale(
    tmp_path: Path,
) -> None:
    manager = ChunkManager(binding=make_test_binding(tmp_path, product="P"), workspace=tmp_path)
    manager.record_run_started(
        product="P",
        run_id="run-a",
        output_path=f"{manager.base_uri.rstrip('/')}/P",
        output_format="zarr",
        size=0,
        meta={"plugin": "test_product"},
        slot_range=(0, 100),
    )
    guard = _make_guard(manager)  # pyright: ignore[reportArgumentType]
    ctx = _make_ctx(resume_existing=True)

    with pytest.raises(ResumeConflictError) as excinfo:
        guard.enforce(ctx=ctx, product="P", slot_range=(0, 100), slot_group=None)

    root = manager.get_product_root("P")
    assert "run-a" in str(excinfo.value)
    assert f"firecube chunks runs abandon --target {root} --all-stale" in render(excinfo.value)

    # Closing the seeding manager stops its heartbeat, so nothing renews the aged marker.
    manager.close()
    markers = list(tmp_path.rglob("attempts/run-a~*.json"))
    assert markers, "run-a has no attempt marker"
    for marker in markers:
        document = json.loads(marker.read_text(encoding="utf-8"))
        marker.write_text(json.dumps({**document, "hb": time.time() - 3600}), encoding="utf-8")

    reader = ChunkManager(binding=make_test_binding(tmp_path, product="P"), workspace=tmp_path)
    try:
        _make_guard(reader).enforce(  # pyright: ignore[reportArgumentType]
            ctx=ctx, product="P", slot_range=(0, 100), slot_group=None
        )
    finally:
        reader.close()


@pytest.mark.unit
def test_a_plain_same_range_start_beside_a_live_run_is_not_told_to_resume(
    tmp_path: Path,
) -> None:
    manager = ChunkManager(binding=make_test_binding(tmp_path, product="P"), workspace=tmp_path)
    try:
        manager.record_run_started(
            product="P",
            run_id="run-a",
            output_path=f"{manager.base_uri.rstrip('/')}/P",
            output_format="zarr",
            size=0,
            meta={"plugin": "test_product"},
            slot_range=(0, 100),
        )
        with pytest.raises(ResumeConflictError) as excinfo:
            _make_guard(manager).enforce(  # pyright: ignore[reportArgumentType]
                ctx=_make_ctx(), product="P", slot_range=(0, 100), slot_group=None
            )
        rendered = render(excinfo.value)
    finally:
        manager.close()

    assert "resume_existing" not in rendered
    assert f"abandon --target {manager.get_product_root('P')} --run-id run-a" in rendered


@pytest.mark.unit
def test_a_plain_same_range_start_beside_a_stale_run_is_told_to_resume(tmp_path: Path) -> None:
    manager = ChunkManager(binding=make_test_binding(tmp_path, product="P"), workspace=tmp_path)
    manager.record_run_started(
        product="P",
        run_id="run-a",
        output_path=f"{manager.base_uri.rstrip('/')}/P",
        output_format="zarr",
        size=0,
        meta={"plugin": "test_product"},
        slot_range=(0, 100),
    )
    manager.close()
    for marker in tmp_path.rglob("attempts/run-a~*.json"):
        document = json.loads(marker.read_text(encoding="utf-8"))
        marker.write_text(json.dumps({**document, "hb": time.time() - 3600}), encoding="utf-8")

    reader = ChunkManager(binding=make_test_binding(tmp_path, product="P"), workspace=tmp_path)
    try:
        with pytest.raises(ResumeConflictError) as excinfo:
            _make_guard(reader).enforce(  # pyright: ignore[reportArgumentType]
                ctx=_make_ctx(), product="P", slot_range=(0, 100), slot_group=None
            )
        rendered = render(excinfo.value)
    finally:
        reader.close()

    assert "--option resume_existing=true" in rendered


@pytest.mark.unit
def test_single_pod_mode_blocks_as_before():
    chunk_manager = _make_chunk_manager([_make_run(slot_range=None)])
    guard = _make_guard(chunk_manager)

    with pytest.raises(ResumeConflictError, match="Non-terminal run"):
        guard.enforce(ctx=_make_ctx(), product="P", slot_range=None)

    chunk_manager.list_spans.assert_not_called()
