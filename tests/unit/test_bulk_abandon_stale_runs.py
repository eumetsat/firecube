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

"""Tests for ChunkManager.abandon_stale_runs — bulk stale-run abandonment.

Covers:
- Dry-run preview (no WAL mutation).
- Fresh-vs-stale segregation with EVENT_RUN_ABANDONED emission on mutation.
- Mid-sweep race where a previewed run transitions to terminal.
- Mid-sweep race where a previewed run receives a fresh heartbeat.
- Empty-input no-op.
- Repeated-call idempotency.
- Crash-recovery idempotency: partial abandon followed by a rerun.
- Concurrent-operator idempotency: two overlapping --all-stale sweeps against
  the same product must not double-abandon any run.
- Damaged run directory (segments present, run.json missing): skipped and reported.
- Enumeration-cost regression (CountingFilesystem): sweep must bound the number
  of runs-directory listings independent of stale count S.
"""

from __future__ import annotations

import json
import logging
import os
import time
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from firecube.cli._recovery import render
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.types import (
    EVENT_RUN_ABANDONED,
    AbandonSweepResult,
    WriteDomain,
)
from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from firecube.core.storage.uri import StorageUri
from firecube.ingestor.errors import ResumeConflictError
from firecube.ingestor.runtime.resume_guard import ResumeGuard
from tests.helpers.ledger import attempt_markers, ledger_entries
from tests.helpers.maintenance import hold_exclusive_maintenance
from tests.helpers.runs import write_intact_run
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import CountingFilesystem, make_counting_local_fs

pytestmark = pytest.mark.unit

_P = "product.zarr"


def _manager(tmp_path: Path, *, product: str = "product.zarr") -> ChunkManager:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    return ChunkManager(binding=make_test_binding(tmp_path, product=product), workspace=workspace)


class _PathCountingFilesystem(CountingFilesystem):
    """CountingFilesystem variant that records which paths were listed."""

    def __init__(self, fs: Any) -> None:
        super().__init__(fs)
        self.ls_paths: list[str] = []

    def ls(self, uri: StorageUri, detail: bool = False, refresh: bool = False) -> list[Any]:
        self.ls_paths.append(uri.path)
        return super().ls(uri, detail=detail, refresh=refresh)


def _counting_manager(
    tmp_path: Path, *, product: str = "product.zarr"
) -> tuple[ChunkManager, _PathCountingFilesystem]:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    _wrapped, real_fs = make_counting_local_fs(tmp_path)
    counting_fs = _PathCountingFilesystem(real_fs)
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, product=product),
        workspace=workspace,
        filesystem=counting_fs,
    )
    return manager, counting_fs


def _runs_ls_count(counting_fs: _PathCountingFilesystem) -> int:
    """Count list calls targeting the ``.firecube/runs`` directory."""
    return sum(1 for path in counting_fs.ls_paths if path.endswith("/.firecube/runs"))


def _before_each_settle(monkeypatch: pytest.MonkeyPatch, hook: Any) -> None:
    """Call ``hook(view)`` right before the sweep settles a stale attempt of the ledger layout.

    Settling an attempt is the ledger's abandon step: it tombstones the attempt's marker and
    numbers the abandon entry. A store written before the ledger is upgraded by the sweep
    itself, so this is the window between the sweep's listing and its first mutation.
    """
    from firecube.core.controlplane import manager as manager_module

    real = manager_module.settle_attempt

    def settle(fs: Any, ledger: Any, control: Any, view: Any) -> Any:
        hook(view)
        return real(fs, ledger, control, view)

    monkeypatch.setattr(manager_module, "settle_attempt", settle)


def _runs_dir(tmp_path: Path, product: str) -> Path:
    return tmp_path / product / ".firecube" / "runs"


def _run_dir(tmp_path: Path, product: str, run_id: str) -> Path:
    return _runs_dir(tmp_path, product) / run_id


def _write_run_json(
    tmp_path: Path,
    *,
    product: str,
    run_id: str,
    status: str,
    updated_at: float,
    started_at: float | None = None,
    completed_at: float | None = None,
    stale_threshold_s: int = 3600,
) -> Path:
    run_dir = _run_dir(tmp_path, product, run_id)
    run_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema_version": "v2",
        "product": product,
        "run_id": run_id,
        "status": status,
        "run_dir": str(run_dir),
        "run_uri": StorageUri.from_local_path(run_dir).to_str(),
        "output_path": str(tmp_path / product),
        "output_format": "zarr",
        "started_at": started_at if started_at is not None else updated_at,
        "updated_at": updated_at,
        "completed_at": completed_at,
        "events": 1,
        "parts": 1,
        "run_stale_threshold_s": stale_threshold_s,
    }
    (run_dir / "run.json").write_text(json.dumps(payload), encoding="utf-8")
    return run_dir


def _wal_segment_count(tmp_path: Path, product: str, run_id: str) -> int:
    run_dir = _run_dir(tmp_path, product, run_id)
    return len(list(run_dir.glob("events-*.jsonl")))


def _read_wal_event_types(tmp_path: Path, product: str, run_id: str) -> list[str]:
    types_seen: list[str] = []
    for segment in sorted(_run_dir(tmp_path, product, run_id).glob("events-*.jsonl")):
        for raw in segment.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            evt = event.get("event_type")
            if isinstance(evt, str):
                types_seen.append(evt)
    return types_seen


def test_dry_run_previews_without_abandoning(tmp_path: Path) -> None:
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    for i in range(3):
        _write_run_json(
            tmp_path,
            product=product,
            run_id=f"stale-{i}",
            status="started",
            updated_at=now - 7200,
        )

    pre_counts = {
        f"stale-{i}": _wal_segment_count(tmp_path, product, f"stale-{i}") for i in range(3)
    }

    try:
        result = manager.abandon_stale_runs(product=product, reason="op-timeout", dry_run=True)
    finally:
        manager.close()

    assert isinstance(result, AbandonSweepResult)
    assert sorted(result.previewed) == [f"stale-{i}" for i in range(3)]
    assert result.abandoned == []
    assert result.skipped_fresh == []
    assert result.skipped_already_terminal == []
    for run_id, count in pre_counts.items():
        assert _wal_segment_count(tmp_path, product, run_id) == count, (
            f"dry-run must not touch WAL segments for {run_id}"
        )


def test_abandons_only_stale_runs_leaving_fresh_alone(tmp_path: Path) -> None:
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    stale_ids = [f"stale-{i}" for i in range(3)]
    fresh_ids = [f"fresh-{i}" for i in range(2)]
    for rid in stale_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 7200
        )
    for rid in fresh_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 60
        )

    fresh_pre_counts = {rid: _wal_segment_count(tmp_path, product, rid) for rid in fresh_ids}

    try:
        result = manager.abandon_stale_runs(product=product, reason="stale-sweep", dry_run=False)
    finally:
        manager.close()

    assert sorted(result.previewed) == sorted(stale_ids)
    assert sorted(result.abandoned) == sorted(stale_ids)
    assert result.skipped_fresh == []
    assert result.skipped_already_terminal == []

    for rid in stale_ids:
        run_meta_path = _run_dir(tmp_path, product, rid) / "run.json"
        payload = json.loads(run_meta_path.read_text(encoding="utf-8"))
        assert payload["status"] == "abandoned", f"{rid} run.json must show terminal status"
        events = _read_wal_event_types(tmp_path, product, rid)
        assert EVENT_RUN_ABANDONED in events, f"{rid} must have EVENT_RUN_ABANDONED"

    for rid in fresh_ids:
        payload = json.loads(
            (_run_dir(tmp_path, product, rid) / "run.json").read_text(encoding="utf-8")
        )
        assert payload["status"] == "started", f"fresh {rid} must remain non-terminal"
        assert _wal_segment_count(tmp_path, product, rid) == fresh_pre_counts[rid]


def test_race_run_becomes_terminal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Another process finalizes a previewed run between preview and mutation."""
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    r_race = "r_race"
    r_other = "z_other"
    _write_run_json(
        tmp_path, product=product, run_id=r_race, status="started", updated_at=now - 7200
    )
    _write_run_json(
        tmp_path, product=product, run_id=r_other, status="started", updated_at=now - 7200
    )

    # The run is finished by its own process between the sweep's reads and its abandon: the
    # completion entry lands before the sweep tombstones the marker it listed.
    finisher = _manager(tmp_path)
    completed: list[str] = []

    def complete_elsewhere(view: Any) -> None:
        if view.run_id == r_race:
            finisher.record_run_terminal(
                product=product,
                run_id=r_race,
                output_path=str(tmp_path / product),
                output_format="zarr",
                size=1,
                meta={},
                status="complete",
            )
            completed.append(r_race)

    _before_each_settle(monkeypatch, complete_elsewhere)

    try:
        result = manager.abandon_stale_runs(product=product, reason="race-test", dry_run=False)
    finally:
        manager.close()
        finisher.close()

    assert completed == [r_race], "the completion never landed between the listing and the abandon"
    assert r_race in result.previewed and r_other in result.previewed
    assert r_race in result.skipped_already_terminal
    assert r_race not in result.abandoned
    assert r_other in result.abandoned
    terminal = [e["kind"] for e in ledger_entries(tmp_path / product) if e["run_id"] == r_race]
    assert terminal == ["complete"], "the run needs exactly one terminal entry, its completion"
    race_json = json.loads((_run_dir(tmp_path, product, r_race) / "run.json").read_text("utf-8"))
    assert race_json["status"] == "complete"

    race_events = _read_wal_event_types(tmp_path, product, r_race)
    assert EVENT_RUN_ABANDONED not in race_events

    other_payload = json.loads(
        (_run_dir(tmp_path, product, r_other) / "run.json").read_text(encoding="utf-8")
    )
    assert other_payload["status"] == "abandoned"


def test_race_run_receives_fresh_heartbeat(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A live pod refreshes updated_at between preview and mutation → skipped_fresh."""
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    r_race = "r_race"
    r_other = "z_other"
    _write_run_json(
        tmp_path, product=product, run_id=r_race, status="started", updated_at=now - 7200
    )
    _write_run_json(
        tmp_path, product=product, run_id=r_other, status="started", updated_at=now - 7200
    )

    # After the upgrade the staleness of a run follows the `hb` of its attempt marker,
    # not run.json. The live pod renews that heartbeat after the sweep listed the markers.
    def renew(view: Any) -> None:
        if view.run_id == r_race:
            (marker,) = (tmp_path / product / ".firecube" / "attempts").glob(f"{r_race}~*.json")
            document = json.loads(marker.read_text(encoding="utf-8"))
            marker.write_text(json.dumps({**document, "hb": time.time()}), encoding="utf-8")

    _before_each_settle(monkeypatch, renew)

    try:
        result = manager.abandon_stale_runs(product=product, reason="race-test", dry_run=False)
    finally:
        manager.close()

    assert r_race in result.previewed and r_other in result.previewed
    assert r_race in result.skipped_fresh
    assert r_race not in result.abandoned
    assert r_other in result.abandoned
    markers = {m["run_id"]: m for m in attempt_markers(tmp_path / product)}
    assert not markers[r_race].get("tomb"), "the renewed attempt was tombstoned"
    assert r_race not in {e["run_id"] for e in ledger_entries(tmp_path / product)}

    race_events = _read_wal_event_types(tmp_path, product, r_race)
    assert EVENT_RUN_ABANDONED not in race_events

    race_payload = json.loads(
        (_run_dir(tmp_path, product, r_race) / "run.json").read_text(encoding="utf-8")
    )
    assert race_payload["status"] == "started", "refreshed run must remain non-terminal"


def test_no_stale_runs_returns_empty_result(tmp_path: Path) -> None:
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    _write_run_json(
        tmp_path, product=product, run_id="fresh", status="started", updated_at=now - 30
    )

    try:
        result = manager.abandon_stale_runs(product=product, reason="noop", dry_run=False)
    finally:
        manager.close()

    assert isinstance(result, AbandonSweepResult)
    assert result.previewed == []
    assert result.abandoned == []
    assert result.skipped_fresh == []
    assert result.skipped_already_terminal == []


def test_idempotent_second_call(tmp_path: Path) -> None:
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    stale_ids = [f"stale-{i}" for i in range(5)]
    for rid in stale_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 7200
        )

    try:
        first = manager.abandon_stale_runs(product=product, reason="first-pass", dry_run=False)
        second = manager.abandon_stale_runs(product=product, reason="second-pass", dry_run=False)
    finally:
        manager.close()

    assert sorted(first.abandoned) == sorted(stale_ids)
    assert second.previewed == []
    assert second.abandoned == []
    assert second.skipped_fresh == []
    assert second.skipped_already_terminal == []

    for rid in stale_ids:
        events = _read_wal_event_types(tmp_path, product, rid)
        assert events.count(EVENT_RUN_ABANDONED) == 1


def test_partial_abandon_crash_recoverable_on_rerun(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash mid-sweep leaves partial state that a second sweep completes.

    Simulates the operator running abandon-stale-runs, having the process
    killed (SIGKILL, OOM, node lost) after partially abandoning runs, and
    re-invoking the command. Idempotency must hold across the crash: no
    duplicate EVENT_RUN_ABANDONED, no re-abandon attempt on terminal runs,
    and every stale run is terminal after the recovery pass.
    """
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    stale_ids = [f"stale-{i}" for i in range(5)]
    for rid in stale_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 7200
        )

    call_count = {"n": 0}
    crash_after = 3

    def crash(_: Any) -> None:  # the process dies before it settles its fourth attempt
        call_count["n"] += 1
        if call_count["n"] > crash_after:
            raise RuntimeError(f"simulated crash after {crash_after} abandonments")

    _before_each_settle(monkeypatch, crash)

    try:
        with pytest.raises(RuntimeError, match=f"simulated crash after {crash_after}"):
            manager.abandon_stale_runs(product=product, reason="first-pass", dry_run=False)
    finally:
        monkeypatch.undo()

    abandoned_after_crash = []
    still_started_after_crash = []
    for rid in stale_ids:
        payload = json.loads(
            (_run_dir(tmp_path, product, rid) / "run.json").read_text(encoding="utf-8")
        )
        if payload["status"] == "abandoned":
            abandoned_after_crash.append(rid)
        elif payload["status"] == "started":
            still_started_after_crash.append(rid)
    assert len(abandoned_after_crash) == crash_after, (
        f"crash simulation should leave exactly {crash_after} runs abandoned; "
        f"got abandoned={abandoned_after_crash}, still_started={still_started_after_crash}"
    )
    assert len(still_started_after_crash) == len(stale_ids) - crash_after

    try:
        second = manager.abandon_stale_runs(product=product, reason="recovery-pass", dry_run=False)
    finally:
        manager.close()

    assert sorted(second.abandoned) == sorted(still_started_after_crash)
    # The crash left the tombstoned markers of the three runs it abandoned: only the sweep removes
    # a marker, so the rerun lists them again, abandons nothing more for them and removes them.
    assert sorted(second.previewed) == sorted(stale_ids)
    assert sorted(second.skipped_already_terminal) == sorted(abandoned_after_crash)
    assert second.skipped_fresh == []
    assert set(second.abandoned).isdisjoint(abandoned_after_crash)
    assert attempt_markers(tmp_path / product) == [], "the rerun left a marker behind"
    abandon_entries = [
        e["run_id"] for e in ledger_entries(tmp_path / product) if e["kind"] == "abandon"
    ]
    assert sorted(abandon_entries) == sorted(stale_ids), "one abandon entry per run, none twice"

    total_abandoned = set(abandoned_after_crash) | set(second.abandoned)
    assert total_abandoned == set(stale_ids)
    for rid in stale_ids:
        payload = json.loads(
            (_run_dir(tmp_path, product, rid) / "run.json").read_text(encoding="utf-8")
        )
        assert payload["status"] == "abandoned", (
            f"{rid} must be terminal after recovery pass; got {payload['status']}"
        )
        events = _read_wal_event_types(tmp_path, product, rid)
        assert events.count(EVENT_RUN_ABANDONED) == 1, (
            f"{rid} must have exactly one EVENT_RUN_ABANDONED across two sweeps; "
            f"got events={events}"
        )


def test_concurrent_all_stale_sweeps_are_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two overlapping --all-stale sweeps must not double-abandon any run.

    Simulates two operators (two ``ChunkManager`` instances against the same
    on-disk control-plane root) running ``abandon_stale_runs`` concurrently.
    Uses deterministic monkeypatch interleaving instead of threads: when
    operator A is about to call ``abandon_run`` on the 5th stale run, operator
    B's full sweep runs first, then A resumes.

    Operator B's ``stale_runs`` is captured up-front so its preview holds
    all 10 stale runs — as it would if both operators listed at nearly the
    same wall time in a real race. The mutation-time re-check inside each
    sweep is what must actually keep the sweeps idempotent.

    Invariants proven:
      - Neither operator raises.
      - Every stale run reaches ``status="abandoned"``.
      - Every stale run has exactly ONE ``EVENT_RUN_ABANDONED`` — no duplicate
        emission from the overlap, no run left non-terminal.
      - Runs the other operator already abandoned surface as
        ``skipped_already_terminal`` on the losing side (no exception, no
        silent double-count into ``abandoned``).
    """
    manager_a = _manager(tmp_path)
    manager_b = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    n_stale = 10
    stale_ids = [f"stale-{i}" for i in range(n_stale)]
    for rid in stale_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 7200
        )

    # The first write upgrades the store; B lists the attempt markers right after, so both
    # operators hold the same listing of ten stale attempts.
    manager_a.repo.open_for_writing(product)
    cached_b_markers = manager_b.repo.attempt_markers(product)
    assert sorted(view.run_id for view in cached_b_markers) == sorted(stale_ids)
    monkeypatch.setattr(manager_b.repo, "attempt_markers", lambda _product: list(cached_b_markers))

    a_call_count = {"n": 0}
    b_result_holder: dict[str, Any] = {}
    trigger_at = 5
    in_b = {"running": False}

    def race(_: Any) -> None:
        if in_b["running"]:  # B's own settles are not A's
            return
        a_call_count["n"] += 1
        if a_call_count["n"] == trigger_at and "result" not in b_result_holder:
            in_b["running"] = True
            try:
                b_result_holder["result"] = manager_b.abandon_stale_runs(
                    product=product, reason="op-b-sweep", dry_run=False
                )
            finally:
                in_b["running"] = False

    _before_each_settle(monkeypatch, race)

    try:
        result_a = manager_a.abandon_stale_runs(product=product, reason="op-a-sweep", dry_run=False)
    finally:
        manager_a.close()
        manager_b.close()

    assert "result" in b_result_holder, "interleave did not fire; test setup is broken"
    result_b = b_result_holder["result"]

    assert isinstance(result_a, AbandonSweepResult)
    assert isinstance(result_b, AbandonSweepResult)

    a_won = set(result_a.abandoned)
    b_won = set(result_b.abandoned)

    assert len(a_won) == trigger_at - 1, (
        f"Op A must abandon exactly {trigger_at - 1} runs before the interleave; "
        f"got {sorted(a_won)}"
    )
    assert len(b_won) == n_stale - (trigger_at - 1), (
        f"Op B must abandon the remaining {n_stale - (trigger_at - 1)} runs; got {sorted(b_won)}"
    )

    assert a_won.isdisjoint(b_won), (
        f"concurrent sweeps must not both claim the same abandonment: "
        f"overlap={sorted(a_won & b_won)}"
    )
    assert a_won | b_won == set(stale_ids), (
        f"union of both operators' abandoned sets must cover all stale ids; "
        f"missing={set(stale_ids) - (a_won | b_won)}"
    )

    assert set(result_a.skipped_already_terminal) == b_won, (
        "Op A must report runs Op B abandoned as skipped_already_terminal"
    )
    assert result_a.skipped_fresh == []

    assert set(result_b.skipped_already_terminal) == a_won, (
        "Op B must report runs Op A abandoned as skipped_already_terminal"
    )
    assert result_b.skipped_fresh == []

    for rid in stale_ids:
        payload = json.loads(
            (_run_dir(tmp_path, product, rid) / "run.json").read_text(encoding="utf-8")
        )
        assert payload["status"] == "abandoned", (
            f"{rid} must be terminal after both concurrent sweeps; got {payload['status']}"
        )
        events = _read_wal_event_types(tmp_path, product, rid)
        assert events.count(EVENT_RUN_ABANDONED) == 1, (
            f"{rid} must have exactly one EVENT_RUN_ABANDONED across concurrent sweeps; "
            f"got events={events}"
        )


def test_sweep_skips_and_reports_damaged_run_directory(tmp_path: Path) -> None:
    """The sweep never abandons a damaged run on the ground of age.

    A run directory with segments and no run.json is damaged: its age cannot be
    trusted. The sweep leaves it untouched, writes no run.json for it and lists it
    in `AbandonSweepResult.skipped_damaged`, while the readable stale runs beside
    it are abandoned as before.
    """
    manager = _manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    stale_ids = [f"stale-{i}" for i in range(5)]
    for rid in stale_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 7200
        )

    orphan_id = "orphan-run"
    orphan_dir = _run_dir(tmp_path, product, orphan_id)
    orphan_dir.mkdir(parents=True)
    orphan_segment = orphan_dir / "events-00000.jsonl"
    orphan_segment.write_text('{"event_type": "noop"}\n', encoding="utf-8")
    old_ts = now - 7200
    os.utime(orphan_segment, (old_ts, old_ts))

    try:
        result = manager.abandon_stale_runs(product=product, reason="orphan-lock", dry_run=False)
    finally:
        manager.close()

    assert orphan_id not in result.abandoned, "a damaged run must not be swept on age"
    assert set(result.abandoned) == set(stale_ids)
    assert set(result.previewed) == set(stale_ids)
    assert result.skipped_damaged == [orphan_id]
    assert result.skipped_fresh == []
    assert result.skipped_already_terminal == []

    assert not (orphan_dir / "run.json").exists(), "the sweep must not materialize a run.json"
    assert EVENT_RUN_ABANDONED not in _read_wal_event_types(tmp_path, product, orphan_id)


def test_enumeration_bounded_by_stale_count(tmp_path: Path) -> None:
    """abandon_stale_runs must not re-list the runs directory once per stale item.

    The mutation loop re-checks each candidate with a targeted single-file
    read, so the number of runs-directory listings stays bounded by the
    preview regardless of how many runs turn out to be stale. Re-listing per
    candidate would make a sweep cost O(N x S) on a product with thousands of
    runs.
    """
    manager, counting_fs = _counting_manager(tmp_path)
    product = "product.zarr"
    now = time.time()

    stale_ids = [f"stale-{i}" for i in range(10)]
    fresh_ids = [f"fresh-{i}" for i in range(10)]
    for rid in stale_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 7200
        )
    for rid in fresh_ids:
        _write_run_json(
            tmp_path, product=product, run_id=rid, status="started", updated_at=now - 60
        )

    counting_fs.reset()
    counting_fs.ls_paths.clear()

    try:
        result = manager.abandon_stale_runs(product=product, reason="bound-test", dry_run=False)
    finally:
        manager.close()

    observed = _runs_ls_count(counting_fs)
    assert observed <= 2, (
        f"abandon_stale_runs listed runs_dir {observed} times for N=20, S=10; "
        "must be bounded (<= 2) independent of stale count. "
        f"Recorded ls paths on runs_dir: "
        f"{[p for p in counting_fs.ls_paths if p.endswith('/.firecube/runs')]}"
    )
    assert len(result.abandoned) == len(stale_ids)


def test_enumeration_bounded_scales_with_N_not_S(tmp_path: Path) -> None:
    """Enumeration cost is constant across differing stale counts.

    Runs (N=50, S=5) and (N=20, S=15) and asserts the number of
    runs-directory listings is bounded in each and varies by at most 1
    between the two, pinning the cost to N rather than S.
    """
    product = "product.zarr"
    now = time.time()

    def _run_case(root: Path, *, stale: int, fresh: int) -> tuple[int, int]:
        root.mkdir()
        mgr, counting = _counting_manager(root, product=product)
        for i in range(stale):
            _write_run_json(
                root,
                product=product,
                run_id=f"stale-{i}",
                status="started",
                updated_at=now - 7200,
            )
        for i in range(fresh):
            _write_run_json(
                root,
                product=product,
                run_id=f"fresh-{i}",
                status="started",
                updated_at=now - 60,
            )
        counting.reset()
        counting.ls_paths.clear()
        try:
            result = mgr.abandon_stale_runs(product=product, reason="scale-test", dry_run=False)
        finally:
            mgr.close()
        return _runs_ls_count(counting), len(result.abandoned)

    ls_a, abandoned_a = _run_case(tmp_path / "case_a", stale=5, fresh=45)
    ls_b, abandoned_b = _run_case(tmp_path / "case_b", stale=15, fresh=5)

    assert abandoned_a == 5
    assert abandoned_b == 15
    assert ls_a <= 2, f"case A (N=50, S=5): {ls_a} runs_dir listings"
    assert ls_b <= 2, f"case B (N=20, S=15): {ls_b} runs_dir listings"
    assert abs(ls_a - ls_b) <= 1, (
        f"listing count scales with stale count S: A(S=5)={ls_a}, B(S=15)={ls_b}"
    )


def _set_heartbeat(root: Path, domain: str, age_s: float) -> None:
    for path in (root / _P / ".firecube" / "claims").iterdir():
        if path.name == GUARD_FILE_NAME:
            continue
        payload = json.loads(path.read_text(encoding="utf-8"))
        if payload["domain"] == domain:
            payload["last_heartbeat_at"] = time.time() - age_s
            path.write_text(json.dumps(payload), encoding="utf-8")


def _seed(stack: ExitStack, root: Path, claims: list[tuple[str, int]]):
    root.mkdir(exist_ok=True)
    manager, fs = _counting_manager(root)
    stack.callback(manager.close)
    now, held = time.time(), []
    runs = (("old", "started", 7200), ("done", "complete", 7200), ("live", "started", 60))
    for rid, status, age in runs:
        end = None if status == "started" else now - age
        kw = {"status": status, "updated_at": now - age, "completed_at": end}
        _write_run_json(root, product=_P, run_id=rid, **kw)
    for i, (owner, age) in enumerate(claims):
        domain = WriteDomain(product=_P, category="zarr_region", name=f"c{i}")
        stack.enter_context(manager.acquire_claim(product=_P, domain=domain, owner_id=owner))
        _set_heartbeat(root, domain.identifier, age)
        held.append(domain.identifier)
    return manager, fs, held


def test_sweep_releases_claims_of_abandoned_runs(tmp_path: Path) -> None:
    manager, product, now = _manager(tmp_path), "product.zarr", time.time()
    with ExitStack() as stack:
        stack.callback(manager.close)
        for rid, t in (("old", now - 7200), ("new", now - 60)):
            _write_run_json(tmp_path, product=product, run_id=rid, status="started", updated_at=t)
            domain = WriteDomain(product=product, category="zarr_region", name=rid)
            stack.enter_context(manager.acquire_claim(product=product, domain=domain, owner_id=rid))
            _set_heartbeat(tmp_path, domain.identifier, 1000 if rid == "old" else 0)
        result = manager.abandon_stale_runs(product=product, reason="r", dry_run=False)
        assert [c.owner_id for c in manager.held_claims(product=product)] == ["new"]
        assert result.abandoned == ["old"]
        assert result.released_claims == [f"{product}:zarr_region:old"]


def test_sweep_releases_claims_left_by_an_abandoned_run(tmp_path: Path) -> None:
    manager, product, then = _manager(tmp_path), "product.zarr", time.time() - 7200
    run_kw = {"status": "abandoned", "updated_at": then, "completed_at": then}
    _write_run_json(tmp_path, product=product, run_id="run-r", **run_kw)
    domain = WriteDomain(product=product, category="zarr_region", name="grp:slot=0")
    try:
        with manager.acquire_claim(product=product, domain=domain, owner_id="run-r:grp"):
            _set_heartbeat(tmp_path, domain.identifier, 1000)
            result = manager.abandon_stale_runs(product=product, reason="finish", dry_run=False)
            assert manager.held_claims(product=product) == ()
            assert result.released_claims == [domain.identifier]
    finally:
        manager.close()


def test_sweep_resolves_no_owner_of_live_slot_claims(tmp_path: Path) -> None:
    ls_counts, kept = [], []
    for n in (2, 20):
        with ExitStack() as stack:
            slots = [(f"live:grp:slot={k}", 0) for k in range(n)]
            manager, fs, _ = _seed(stack, tmp_path / f"n{n}", slots)
            fs.reset()
            manager.abandon_stale_runs(product=_P, reason="r", dry_run=False)
            ls_counts.append(fs.counts["ls"])
            kept.append(len(manager.held_claims(product=_P)))
    assert kept == [2, 20]
    assert ls_counts[0] == ls_counts[1], f"ls calls grow with claims (2 vs 20): {ls_counts}"


def test_sweep_releases_only_stale_claims(tmp_path: Path) -> None:
    with ExitStack() as stack:
        mgr, _, ids = _seed(stack, tmp_path, [(o, a) for a in (999, 0) for o in ("old", "done")])
        result = mgr.abandon_stale_runs(product=_P, reason="r", dry_run=False)
        assert result.released_claims == sorted(ids[:2])
        assert result.skipped_claims == sorted(ids[2:])


def test_sweep_keeps_a_claim_renewed_before_its_delete(tmp_path, monkeypatch):
    with ExitStack() as stack:
        manager, _, (domain,) = _seed(stack, tmp_path, [("done", 1000)])
        listing = ChunkManager._list_claims_to_release

        def renew_after_listing(self: ChunkManager, **kwargs: Any) -> Any:
            claims = listing(self, **kwargs)
            _set_heartbeat(tmp_path, domain, 0)  # the holder renews before the sweep deletes
            return claims

        # The manager is slotted, so the class method is patched, not the instance.
        monkeypatch.setattr(ChunkManager, "_list_claims_to_release", renew_after_listing)
        result = manager.abandon_stale_runs(product=_P, reason="r", dry_run=False)
        assert (result.released_claims, result.skipped_claims) == ([], [domain])
        assert [c.domain for c in manager.held_claims(product=_P)] == [domain]


def test_dry_run_previews_claim_releases(tmp_path: Path) -> None:
    with ExitStack() as stack:
        manager, _, held = _seed(stack, tmp_path, [("old", 1000), ("done", 1000), ("done", 0)])
        result = manager.abandon_stale_runs(product=_P, reason="r", dry_run=True)
        assert (result.previewed, result.abandoned) == (["old"], [])
        assert (result.released_claims, result.skipped_claims) == (sorted(held[:2]), held[2:])
        assert len(manager.held_claims(product=_P)) == 3


def test_sweep_reports_the_claim_of_an_owner_that_names_a_terminal_and_an_unfinished_run(
    tmp_path: Path,
) -> None:
    """Owner `done:grp` names the terminal run `done` and the fresh started run `done:grp`.

    The owner is ambiguous, so the stale claim stays held and the sweep reports it in
    `skipped_claims`; it neither releases it nor leaves it unreported.
    """
    now = time.time()
    _write_run_json(
        tmp_path,
        product=_P,
        run_id="done",
        status="complete",
        updated_at=now - 7200,
        completed_at=now,
    )
    _write_run_json(tmp_path, product=_P, run_id="done:grp", status="started", updated_at=now - 60)
    domain = WriteDomain(product=_P, category="zarr_region", name="grp")
    with ExitStack() as stack:
        manager = _manager(tmp_path)
        stack.callback(manager.close)
        stack.enter_context(manager.acquire_claim(product=_P, domain=domain, owner_id="done:grp"))
        _set_heartbeat(tmp_path, domain.identifier, 1000)
        result = manager.abandon_stale_runs(product=_P, reason="r", dry_run=False)
        assert [c.domain for c in manager.held_claims(product=_P)] == [domain.identifier]
    assert result.abandoned == []
    assert result.released_claims == []
    assert result.skipped_claims == [domain.identifier]


@pytest.mark.parametrize("how", ["sweep", "abandon_command"])
def test_run_abandoned_by_another_process_loses_or_tombstones_its_marker(
    tmp_path: Path, how: str
) -> None:
    """The sweep removes the marker of a stale run it abandons; the abandon command tombstones it.

    The marker is the one the run's own writer left, so the fixture holds a real marker before
    the abandon, and its heartbeat is a long time old. Only the sweep, which retires the claims
    of the attempt first, removes a marker that its own attempt does not remove.
    """
    store = tmp_path / "cube.zarr"
    for run_id in ("gone", "kept"):
        write_intact_run(store, label="p", run_id=run_id, status="started")
    path = store / ".firecube/runs/gone/run.json"
    record = json.loads(path.read_text(encoding="utf-8"))
    path.write_text(json.dumps({**record, "updated_at": time.time() - 864000}), encoding="utf-8")
    for marker in (store / ".firecube/attempts").glob("*.json"):
        document = json.loads(marker.read_text(encoding="utf-8"))
        if document["run_id"] == "gone":
            marker.write_text(json.dumps({**document, "hb": 1.0}), encoding="utf-8")

    def markers() -> dict[str, bool]:
        return {m["run_id"]: bool(m["tomb"]) for m in attempt_markers(store)}

    assert markers() == {"gone": False, "kept": False}, "the writer must have left both markers"
    if how == "sweep":
        manager = ChunkManager(
            binding=make_test_binding(tmp_path, product=store.name, label="p"),
            workspace=tmp_path / "workspace",
        )
        try:
            assert manager.abandon_stale_runs(product="p", reason="r", dry_run=False).abandoned == [
                "gone"
            ]
        finally:
            manager.close()
    else:
        flags = ["--target", store.as_uri(), "--run-id", "gone", "--reason", "r"]
        result = CliRunner().invoke(
            cli, ["chunks", "runs", "abandon", *flags, "--yes-i-really-mean-it"]
        )
        assert result.exit_code == 0, result.output

    assert json.loads(path.read_text(encoding="utf-8"))["status"] == "abandoned"
    assert markers() == ({"kept": False} if how == "sweep" else {"gone": True, "kept": False})


def _live_maintenance_run(tmp_path: Path, stack: ExitStack) -> tuple[ChunkManager, ChunkManager]:
    """Process one holds the exclusive claim and a started run that looks stale on disk.

    Returns the holder and a second manager on the same product. `stack` releases the claim.
    """
    holder, other = _manager(tmp_path), _manager(tmp_path)
    handle = stack.enter_context(hold_exclusive_maintenance(holder, _P, "rel-run"))
    try:
        handle._stop.set()  # no real renewal may undo a heartbeat a test ages on disk
        if handle._thread is not None:
            handle._thread.join()
        holder.record_maintenance_started(product=_P, run_id="rel-run", op="release_create")
        path = _run_dir(tmp_path, _P, "rel-run") / "run.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["updated_at"] = time.time() - 7200
        path.write_text(json.dumps(payload), encoding="utf-8")
        for marker in (tmp_path / _P / ".firecube" / "attempts").glob("rel-run~*.json"):
            document = json.loads(marker.read_text(encoding="utf-8"))  # stale by its heartbeat
            marker.write_text(json.dumps({**document, "hb": time.time() - 7200}), encoding="utf-8")
    except BaseException:
        stack.close()
        raise
    return holder, other


def _run_status(tmp_path: Path, run_id: str) -> str:
    return json.loads((_run_dir(tmp_path, _P, run_id) / "run.json").read_text("utf-8"))["status"]


def test_sweep_skips_a_stale_run_whose_exclusive_claim_is_fresh(tmp_path: Path) -> None:
    stack = ExitStack()
    holder, other = _live_maintenance_run(tmp_path, stack)
    try:
        preview = other.abandon_stale_runs(product=_P, reason="sweep", dry_run=True)
        result = other.abandon_stale_runs(product=_P, reason="sweep", dry_run=False)
    finally:
        stack.close()
        holder.close()
        other.close()
    assert "rel-run" not in preview.previewed, "a run with a fresh claim is not previewed"
    assert result.skipped_fresh == ["rel-run"]
    assert result.abandoned == []
    assert _run_status(tmp_path, "rel-run") == "started"


def test_sweep_does_not_abandon_on_a_claim_listing_that_aged_during_the_sweep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = ExitStack()
    holder, other = _live_maintenance_run(tmp_path, stack)
    domain = "product.zarr:maintenance:exclusive"
    _set_heartbeat(tmp_path, domain, 1000)
    listing = other.repo.list_product_claims

    def list_then_heartbeat(**kwargs: Any) -> list[Any]:
        claims = listing(**kwargs)  # the snapshot shows a stale claim
        _set_heartbeat(tmp_path, domain, 0)  # the holder renews before the sweep acts
        return claims

    monkeypatch.setattr(other.repo, "list_product_claims", list_then_heartbeat)
    try:
        result = other.abandon_stale_runs(product=_P, reason="sweep", dry_run=False)
    finally:
        stack.close()
        holder.close()
        other.close()
    assert result.abandoned == []
    assert result.skipped_fresh == ["rel-run"]
    assert _run_status(tmp_path, "rel-run") == "started"


def test_sweep_skips_a_run_whose_stale_claim_heartbeat_moved_but_is_still_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = ExitStack()
    holder, other = _live_maintenance_run(tmp_path, stack)
    domain = "product.zarr:maintenance:exclusive"
    _set_heartbeat(tmp_path, domain, 1000)
    listing = other.repo.list_product_claims

    def list_then_move_heartbeat(**kwargs: Any) -> list[Any]:
        claims = listing(**kwargs)
        _set_heartbeat(tmp_path, domain, 500)  # renewed, yet older than the 120 s threshold
        return claims

    monkeypatch.setattr(other.repo, "list_product_claims", list_then_move_heartbeat)
    try:
        result = other.abandon_stale_runs(product=_P, reason="sweep", dry_run=False)
    finally:
        stack.close()
        holder.close()
        other.close()
    assert result.abandoned == []
    assert result.skipped_fresh == ["rel-run"]
    assert _run_status(tmp_path, "rel-run") == "started"


def test_clear_stale_claims_skips_a_claim_whose_heartbeat_moved_but_is_still_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _manager(tmp_path)
    domain = WriteDomain(product=_P, category="zarr_region", name="moved")
    listing = manager.repo.list_stale_claims

    def list_then_move_heartbeat(**kwargs: Any) -> list[Any]:
        claims = listing(**kwargs)
        _set_heartbeat(tmp_path, domain.identifier, 500)  # renewed, yet older than 120 s
        return claims

    with manager.acquire_claim(product=_P, domain=domain, owner_id="moved"):
        _set_heartbeat(tmp_path, domain.identifier, 1000)
        monkeypatch.setattr(manager.repo, "list_stale_claims", list_then_move_heartbeat)
        attempts: list[str] = []
        monkeypatch.setattr(
            manager.repo.claims, "release_claim_if_unchanged", lambda **kw: attempts.append("x")
        )
        result = manager.clear_stale_claims(product=_P, dry_run=False)
        assert attempts == [], "a claim whose heartbeat moved is not offered for release"
        assert [c.domain for c in manager.held_claims(product=_P)] == [domain.identifier]
        assert result.previewed == [domain.identifier]
        assert result.skipped_fresh == [domain.identifier]
        assert result.cleared == []
    manager.close()


@pytest.mark.parametrize("outcome", ["completed", "failed"])
def test_record_after_another_process_abandoned_the_run_raises_and_changes_nothing(
    tmp_path: Path, outcome: str
) -> None:
    from firecube.core.errors import FirecubeError

    stack = ExitStack()
    holder, other = _live_maintenance_run(tmp_path, stack)
    try:
        _set_heartbeat(tmp_path, "product.zarr:maintenance:exclusive", 1000)  # the claim is stale
        assert other.abandon_stale_runs(product=_P, reason="gone", dry_run=False).abandoned == [
            "rel-run"
        ]
        run_dir = _run_dir(tmp_path, _P, "rel-run")
        before = {p.name: p.read_bytes() for p in run_dir.iterdir()}
        kwargs: dict[str, Any] = {"product": _P, "run_id": "rel-run", "op": "release_create"}
        record = getattr(holder, f"record_maintenance_{outcome}")
        if outcome == "failed":
            kwargs["error"] = "boom"
        with pytest.raises(FirecubeError, match="abandoned") as raised:
            record(**kwargs)
        after = {p.name: p.read_bytes() for p in run_dir.iterdir()}
    finally:
        stack.close()
        holder.close()
        other.close()
    error = raised.value
    assert type(error).__name__ == "RunAlreadyTerminalError"  # the named control-plane error
    assert "ManifestError" in [cls.__name__ for cls in type(error).__mro__]
    assert after == before, "run.json and the event segments stay as the abandon left them"
    assert _run_status(tmp_path, "rel-run") == "abandoned"


def test_sweep_skips_a_run_whose_run_json_turns_corrupt_during_the_abandon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sweep never abandons a damaged run on age alone, and the content of a run
    record never makes it raise. A run whose run.json turns unreadable after the sweep's
    last damage check, inside the abandon, is skipped and named as damaged: it keeps the
    corrupt bytes, is not recorded abandoned and has no abandonment event."""
    manager = _manager(tmp_path)
    run_dir = _write_run_json(
        tmp_path, product=_P, run_id="stale-1", status="started", updated_at=time.time() - 7200
    )
    corrupted: list[str] = []

    def corrupt(view: Any) -> None:
        (run_dir / "run.json").write_text("{not json", encoding="utf-8")
        corrupted.append(view.run_id)

    _before_each_settle(monkeypatch, corrupt)
    try:
        result = manager.abandon_stale_runs(product=_P, reason="sweep", dry_run=False)
    finally:
        manager.close()
    assert corrupted == ["stale-1"], "the corruption must land right before the abandon is settled"
    assert result.skipped_damaged == ["stale-1"]
    assert result.abandoned == []
    assert result.skipped_fresh == []
    assert result.skipped_already_terminal == []
    assert (run_dir / "run.json").read_text(encoding="utf-8") == "{not json"
    assert EVENT_RUN_ABANDONED not in _read_wal_event_types(tmp_path, _P, "stale-1")


def test_abandon_run_on_a_corrupt_run_json_by_id_still_recovers_it(tmp_path: Path) -> None:
    manager = _manager(tmp_path)
    run_dir = _write_run_json(
        tmp_path, product=_P, run_id="stale-1", status="started", updated_at=time.time() - 7200
    )
    (run_dir / "run.json").write_text("{not json", encoding="utf-8")
    try:
        outcome = manager.abandon_run(product=_P, run_id="stale-1", reason="recover")
    finally:
        manager.close()
    assert outcome["abandoned"] is True
    assert _run_status(tmp_path, "stale-1") == "abandoned"
    assert EVENT_RUN_ABANDONED in _read_wal_event_types(tmp_path, _P, "stale-1")


def test_sweep_skips_run_json_that_turns_corrupt_after_the_claim_listing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _manager(tmp_path)
    run_dir = _write_run_json(
        tmp_path, product=_P, run_id="stale-1", status="started", updated_at=time.time() - 7200
    )
    listing = ChunkManager._list_claims_to_release

    def corrupt_after_listing(self: ChunkManager, **kwargs: Any) -> Any:
        claims = listing(self, **kwargs)
        (run_dir / "run.json").write_text("{not json", encoding="utf-8")
        return claims

    # The manager is slotted, so the class method is patched, not the instance.
    monkeypatch.setattr(ChunkManager, "_list_claims_to_release", corrupt_after_listing)
    try:
        result = manager.abandon_stale_runs(product=_P, reason="sweep", dry_run=False)
    finally:
        manager.close()
    assert result.abandoned == []
    assert result.skipped_damaged == ["stale-1"]
    assert (run_dir / "run.json").read_text(encoding="utf-8") == "{not json"
    assert [p.name for p in run_dir.iterdir()] == ["run.json"], "no event segment is written"


@pytest.mark.parametrize("damage", ["corrupt_run_json", "deleted_run_json", "invalid_field"])
@pytest.mark.parametrize("outcome", ["completed", "failed"])
def test_record_refuses_an_unreadable_run_record_beside_event_segments_and_changes_nothing(
    tmp_path: Path, outcome: str, damage: str
) -> None:
    from firecube.core.errors import ControlPlaneCorruptionError

    holder = _manager(tmp_path)
    try:
        holder.record_maintenance_started(product=_P, run_id="rel-run", op="release_create")
        holder.record_span(product=_P, run_id="rel-run", batch_id="b", group="g", status="active")
        run_dir = _run_dir(tmp_path, _P, "rel-run")
        run_json = run_dir / "run.json"
        if damage == "corrupt_run_json":
            run_json.write_text("{not json", encoding="utf-8")
        elif damage == "invalid_field":
            payload = json.loads(run_json.read_text(encoding="utf-8"))
            payload.update(status="abandoned", updated_at="not-a-timestamp")
            run_json.write_text(json.dumps(payload), encoding="utf-8")
        else:
            run_json.unlink()
        assert any(p.name != "run.json" for p in run_dir.iterdir()), "event segments must exist"
        before = {p.name: p.read_bytes() for p in run_dir.iterdir()}
        kwargs: dict[str, Any] = {"product": _P, "run_id": "rel-run", "op": "release_create"}
        if outcome == "failed":
            kwargs["error"] = "boom"
        with pytest.raises(ControlPlaneCorruptionError):
            getattr(holder, f"record_maintenance_{outcome}")(**kwargs)
        after_refusal = {p.name: p.read_bytes() for p in run_dir.iterdir()}
    finally:
        holder.close()  # must not publish the queued event over the unreadable record
    after_close = {p.name: p.read_bytes() for p in run_dir.iterdir()}
    assert after_refusal == before, "run.json and every event segment stay byte-identical"
    assert after_close == before, "closing the manager publishes no segment and rewrites nothing"


@pytest.mark.parametrize("outcome", ["completed", "failed"])
def test_record_with_no_run_json_and_no_segments_still_records(
    tmp_path: Path, outcome: str
) -> None:
    holder = _manager(tmp_path)
    try:
        kwargs: dict[str, Any] = {"product": _P, "run_id": "fresh-run", "op": "release_create"}
        if outcome == "failed":
            kwargs["error"] = "boom"
        getattr(holder, f"record_maintenance_{outcome}")(**kwargs)
    finally:
        holder.close()
    status = json.loads((_run_dir(tmp_path, _P, "fresh-run") / "run.json").read_text("utf-8"))[
        "status"
    ]
    assert status == ("complete" if outcome == "completed" else "failed")


@pytest.mark.parametrize("outcome", ["terminal_complete", "terminal_failed", "failed"])
def test_run_record_after_another_manager_abandoned_the_run_raises_and_keeps_it_abandoned(
    tmp_path: Path, outcome: str
) -> None:
    """The run's own terminal records refuse once a second manager abandoned the run.

    The refusal is `RunAlreadyTerminalError`; run.json and the event segments stay as the
    abandon left them, before and after both managers close. The abandon itself released
    the claim the run owned, so the claim listing is empty throughout. The maintenance records
    already refuse the same way (see the test above); this pins the ingest-family records
    `record_run_terminal` and `record_run_failed`.
    """
    from firecube.core.controlplane.types import RunAlreadyTerminalError

    first, second = _manager(tmp_path), _manager(tmp_path)
    domain = WriteDomain(product=_P, category="zarr_region", name="run-a:slot=0")
    common: dict[str, Any] = {
        "product": _P,
        "run_id": "run-a",
        "output_path": str(tmp_path / _P),
        "output_format": "zarr",
        "size": 0,
        "meta": {},
    }
    run_dir = _run_dir(tmp_path, _P, "run-a")
    before: dict[str, bytes] = {}
    after: dict[str, bytes] = {}
    claims: list[Any] = []
    try:
        first.record_run_started(**common)
        with first.acquire_claim(product=_P, domain=domain, owner_id="run-a:grp"):
            second.abandon_run(product=_P, run_id="run-a", reason="operator")
            before = {p.name: p.read_bytes() for p in run_dir.iterdir()}
            with pytest.raises(RunAlreadyTerminalError):
                if outcome == "failed":
                    first.record_run_failed(**common, error="boom")
                else:
                    status = "complete" if outcome == "terminal_complete" else "failed"
                    first.record_run_terminal(**common, status=status)
            claims = list(first.held_claims(product=_P))
        after = {p.name: p.read_bytes() for p in run_dir.iterdir()}
    finally:
        first.close()  # closing flushes cached writers, so a queued event would surface here
        second.close()
    after_close = {p.name: p.read_bytes() for p in run_dir.iterdir()}
    assert after == before, "run.json and the event segments stay as the abandon left them"
    assert after_close == before, "closing both managers publishes no event over the abandon"
    assert _run_status(tmp_path, "run-a") == "abandoned"
    assert claims == [], "the abandon released the claim the run owned"


def test_sweep_live_restart_does_not_report_a_run_live_under_a_newer_attempt(
    tmp_path: Path,
) -> None:
    """A run started again by a second process is live; the sweep skips it and does not abandon it.

    The first process's attempt marker is old on disk, the second process's is fresh. The sweep
    settles the old attempt only, so the run is listed as skipped fresh, numbers nothing in the
    ledger, and the second process still completes it.
    """
    store = tmp_path / _P
    common: dict[str, Any] = {
        "product": _P,
        "run_id": "r",
        "output_path": str(store),
        "output_format": "zarr",
        "size": 1,
        "meta": {},
    }

    def run_kinds() -> list[str]:
        return [e["kind"] for e in ledger_entries(store) if e["run_id"] == "r"]

    first, second = _manager(tmp_path), _manager(tmp_path)
    try:
        first.record_run_started(**common)
        second.record_run_started(**common)
        old = [m for m in attempt_markers(store) if m["tomb"]]
        assert [m["run_id"] for m in old] == ["r"], "the restart tombstones the first attempt"
        for path in (store / ".firecube/attempts").glob("r~*.json"):
            document = json.loads(path.read_text(encoding="utf-8"))
            if document["tomb"]:
                path.write_text(json.dumps({**document, "hb": 1.0}), encoding="utf-8")
        assert run_kinds() == ["abandon"]
        live = [m for m in attempt_markers(store) if not m["tomb"]]
        assert len(live) == 1, "the restart leaves exactly one untombstoned attempt"

        result = second.abandon_stale_runs(product=_P, reason="r", dry_run=False)

        assert result.abandoned == []
        assert result.skipped_fresh == ["r"]
        left = [(m["attempt"], m["tomb"]) for m in attempt_markers(store)]
        assert left == [(live[0]["attempt"], False)], (
            "the sweep still settles the old attempt, and only the newer live marker remains"
        )
        assert run_kinds() == ["abandon"], "the sweep numbers nothing for a live run"
        assert _run_status(tmp_path, "r") == "started"
        second.record_run_terminal(**common, status="complete")
    finally:
        first.close()
        second.close()
    assert run_kinds() == ["abandon", "complete"]
    assert _run_status(tmp_path, "r") == "complete"


def _guard_refusal(manager: ChunkManager) -> str:
    """The text with which the resume guard refuses a new ingest of the product."""
    guard = ResumeGuard(
        plugin_name="t", chunk_manager=manager, log=logging.getLogger(), slice_meta_keys=()
    )
    with pytest.raises(ResumeConflictError) as raised:
        guard._check_non_terminal_runs(product=_P, force_reingest=False)
    return render(raised.value)


def test_guard_refuses_a_restarted_run_with_its_own_refusal_not_the_sweep_of_an_abandoned_one(
    tmp_path: Path,
) -> None:
    """The restart abandons the old attempt, whose marker holds a winning token; the fresh one has none.

    The run is live under the fresh attempt, so the refusal is the one for an unfinished run and
    does not tell the operator to sweep it as if it were abandoned.
    """
    common: dict[str, Any] = {"product": _P, "run_id": "r", "output_path": "file:///tmp/x"}
    common |= {"output_format": "zarr", "size": 1, "meta": {}}
    first, second = _manager(tmp_path), _manager(tmp_path)
    try:
        first.record_run_started(**common)
        second.record_run_started(**common)
        assert [m["tomb"] for m in attempt_markers(tmp_path / _P)].count(True) == 1

        assert second.marked_attempt(product=_P, run_id="r") is None
        text = _guard_refusal(second)

        assert "Non-terminal" in text
        assert "abandoned as ledger entry" not in text and "--all-stale" not in text
        second.record_run_terminal(**common, status="complete")
    finally:
        first.close()
        second.close()
    assert _run_status(tmp_path, "r") == "complete"


@pytest.mark.parametrize("token_entry", ["won_abandon", "lost_completion"])
def test_marked_attempt_names_the_entry_that_won_the_attempt_not_one_that_lost_it(
    tmp_path: Path, token_entry: str
) -> None:
    """A marker token found in the ledger names the sweep only when its entry decided the attempt.

    The attempt was abandoned as entry 1. When the marker's token is that abandon, the guard
    names it. When the token belongs to a completion that the same attempt wrote after the
    abandon (entry 2), that completion lost, so nothing names the run complete or abandoned
    and the guard keeps its refusal for an unfinished run.
    """
    manager = _manager(tmp_path)
    store = tmp_path / _P
    common: dict[str, Any] = {"product": _P, "run_id": "r", "output_path": str(store)}
    common |= {"output_format": "zarr", "size": 1, "meta": {}}
    try:
        manager.record_run_started(**common)
        manager.abandon_run(product=_P, run_id="r", reason="gone")
        (abandon,) = ledger_entries(store)
        token = abandon["op"]
        if token_entry == "lost_completion":
            token = f"complete:{abandon['attempt']}"
            late = {**abandon, "kind": "complete", "n": 2, "op": token}
            manager.repo.ledger(_P).append(late, first=2)
        (marker,) = (store / ".firecube/attempts").glob("r~*.json")
        document = json.loads(marker.read_text(encoding="utf-8"))
        marker.write_text(json.dumps({**document, "op": token, "seen": 0}), encoding="utf-8")

        marked = manager.marked_attempt(product=_P, run_id="r")
        text = _guard_refusal(manager)
    finally:
        manager.close()

    if token_entry == "won_abandon":
        assert marked is not None and (marked.state, marked.entry) == ("abandoned", 1)
        assert "abandoned as ledger entry 1" in text
        assert "chunks runs abandon" in text and "--all-stale" in text
    else:
        assert marked is None
        assert "Non-terminal" in text
        assert "ledger entry" not in text and "--all-stale" not in text
