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

"""Concurrency tests for two ingestor instances targeting the same product.

When two ingestor runs share a product, the control-plane claim service must
serialize them: exactly one writer wins the write-domain claim, and any
contending writer fails with ``ClaimConflictError``. The WAL projection
must then show exactly the winner's run with no duplicate active spans,
regardless of which ``resume_existing``/``force_reingest`` mode each writer
intended to use.

Each thread simulates a single ingestor run by calling ``ChunkManager``
APIs directly (``acquire_claim`` -> ``record_run_started`` ->
``record_span`` -> ``record_run_terminal``), not by running a full ingest
pipeline. Barriers synchronise the threads at the contention point and after
the claim attempt so the winner cannot release before the peer has attempted
to acquire the same claim.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import warnings
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path

import pytest
from click.testing import CliRunner

# Hard test dependency: the child processes run this fixture plugin, so its
# absence must fail collection loudly instead of skipping.
from direct_zarr_capable_test_plugin import DirectZarrCapableTestIngestor

from firecube.cli._errors import render
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.controlplane import manager as manager_module
from firecube.core.controlplane.types import WriteDomain, run_admission_domain
from firecube.core.errors import ClaimConflictError, ClaimLostError
from firecube.core.filesystem import conditional
from firecube.core.storage.uri import StorageUri
from firecube.plugin_sdk import PluginContext, ZarrArraySpec, ZarrGroupSpec, register_ingestor
from tests.helpers.kill import KILLED, run_command
from tests.helpers.ledger import attempt_markers, ledger_entries
from tests.helpers.storage import make_test_binding

pytestmark = [pytest.mark.integration, pytest.mark.concurrency]

_PRODUCT = "product.zarr"
_GROUP = "F024"
_TIME_MIN = "2024-01-01T00:00:00"
_TIME_MAX = "2024-01-02T00:00:00"
_JOIN_TIMEOUT_S = 30.0
_BARRIER_TIMEOUT_S = 30.0


@dataclass(slots=True)
class _ThreadOutcome:
    owner_id: str
    mode: str
    claim_acquired: bool
    run_recorded: bool
    error: BaseException | None = None
    unexpected_errors: list[BaseException] = field(default_factory=list)


def _simulate_ingestor(
    *,
    tmp_path: Path,
    owner_id: str,
    mode: str,
    barrier: threading.Barrier,
    claim_attempt_barrier: threading.Barrier,
    outcomes: list[_ThreadOutcome],
    lock: threading.Lock,
) -> None:
    binding = make_test_binding(tmp_path, product=_PRODUCT)
    workspace = tmp_path / f"workspace-{owner_id}"
    workspace.mkdir(exist_ok=True)
    manager = ChunkManager(binding=binding, workspace=workspace)
    domain = WriteDomain(product=_PRODUCT, category="zarr_append", name=_GROUP)
    output_path = f"{manager.base_uri.rstrip('/')}/{_PRODUCT}"
    meta = {"plugin": "test_concurrency", "group": _GROUP, "mode": mode}

    outcome = _ThreadOutcome(owner_id=owner_id, mode=mode, claim_acquired=False, run_recorded=False)

    def wait_for_peer_claim_attempt() -> bool:
        try:
            claim_attempt_barrier.wait(timeout=_BARRIER_TIMEOUT_S)
            return True
        except threading.BrokenBarrierError as exc:
            outcome.unexpected_errors.append(exc)
            outcome.error = exc
            return False

    try:
        barrier.wait(timeout=_BARRIER_TIMEOUT_S)

        try:
            handle = manager.acquire_claim(product=_PRODUCT, domain=domain, owner_id=owner_id)
        except ClaimConflictError as exc:
            outcome.error = exc
            wait_for_peer_claim_attempt()
            return
        except BaseException as exc:
            outcome.unexpected_errors.append(exc)
            outcome.error = exc
            wait_for_peer_claim_attempt()
            return

        outcome.claim_acquired = True
        if not wait_for_peer_claim_attempt():
            return
        try:
            manager.record_run_started(
                product=_PRODUCT,
                run_id=owner_id,
                output_path=output_path,
                output_format="zarr",
                size=0,
                meta=meta,
            )
            manager.record_span(
                product=_PRODUCT,
                run_id=owner_id,
                batch_id=f"batch-{owner_id}",
                group=_GROUP,
                status="active",
                coverage=SpanCoverage(
                    group=_GROUP,
                    arrays=[f"{_GROUP}/FWI"],
                    time_index_ranges=[[0, 1]],
                    time_min=_TIME_MIN,
                    time_max=_TIME_MAX,
                ),
                meta={
                    **meta,
                    "time_min": _TIME_MIN,
                    "time_max": _TIME_MAX,
                },
            )
            manager.record_run_terminal(
                product=_PRODUCT,
                run_id=owner_id,
                output_path=output_path,
                output_format="zarr",
                size=1,
                meta=meta,
                status="complete",
            )
            outcome.run_recorded = True
        finally:
            handle.release()
    finally:
        with lock:
            outcomes.append(outcome)
        manager.close()


def _spawn_contention(
    tmp_path: Path,
    *,
    mode_a: str,
    mode_b: str,
) -> tuple[list[_ThreadOutcome], tuple[threading.Thread, threading.Thread]]:
    barrier = threading.Barrier(2)
    claim_attempt_barrier = threading.Barrier(2)
    outcomes: list[_ThreadOutcome] = []
    lock = threading.Lock()

    threads = (
        threading.Thread(
            target=_simulate_ingestor,
            kwargs={
                "tmp_path": tmp_path,
                "owner_id": "run-a",
                "mode": mode_a,
                "barrier": barrier,
                "claim_attempt_barrier": claim_attempt_barrier,
                "outcomes": outcomes,
                "lock": lock,
            },
            name=f"ingestor-a-{mode_a}",
        ),
        threading.Thread(
            target=_simulate_ingestor,
            kwargs={
                "tmp_path": tmp_path,
                "owner_id": "run-b",
                "mode": mode_b,
                "barrier": barrier,
                "claim_attempt_barrier": claim_attempt_barrier,
                "outcomes": outcomes,
                "lock": lock,
            },
            name=f"ingestor-b-{mode_b}",
        ),
    )
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=_JOIN_TIMEOUT_S)
    return outcomes, threads


def _assert_threads_joined(threads: tuple[threading.Thread, threading.Thread]) -> None:
    for t in threads:
        assert not t.is_alive(), (
            f"Thread {t.name!r} did not finish within {_JOIN_TIMEOUT_S}s; "
            "possible deadlock in claim service or WAL writer."
        )


def _assert_contention_outcome(outcomes: list[_ThreadOutcome]) -> _ThreadOutcome:
    assert len(outcomes) == 2, f"Expected 2 thread outcomes, got {len(outcomes)}: {outcomes!r}"
    unexpected = [exc for outcome in outcomes for exc in outcome.unexpected_errors]
    assert not unexpected, f"Unexpected exception types raised during contention: {unexpected!r}"

    winners = [o for o in outcomes if o.claim_acquired]
    losers = [o for o in outcomes if not o.claim_acquired]
    assert len(winners) == 1, (
        f"Expected exactly 1 claim winner; got {len(winners)} winners "
        f"and {len(losers)} losers. Outcomes: {outcomes!r}"
    )
    assert len(losers) == 1, (
        f"Expected exactly 1 claim loser; got {len(losers)}. Outcomes: {outcomes!r}"
    )

    winner = winners[0]
    loser = losers[0]
    assert winner.run_recorded, (
        f"Claim winner {winner.owner_id!r} did not record the full run lifecycle; "
        "the WAL projection will be incomplete."
    )
    assert not loser.run_recorded, (
        f"Claim loser {loser.owner_id!r} recorded run lifecycle events "
        "despite losing the claim race; this is the bug class this test guards."
    )
    assert isinstance(loser.error, ClaimConflictError), (
        f"Expected loser to raise ClaimConflictError, got "
        f"{type(loser.error).__name__}: {loser.error!r}"
    )
    assert "claim conflict" in str(loser.error).lower(), (
        f"Loser error message must identify itself as a claim conflict "
        f"(per claims contract); got: {loser.error!r}"
    )
    return winner


def _verify_wal_projection_single_run(tmp_path: Path, winner: _ThreadOutcome) -> None:
    verify_workspace = tmp_path / "workspace-verify"
    verify_workspace.mkdir(exist_ok=True)
    verifier = ChunkManager(
        binding=make_test_binding(tmp_path, product=_PRODUCT),
        workspace=verify_workspace,
    )
    try:
        runs = verifier.list_runs(product=_PRODUCT)
        assert len(runs) == 1, (
            f"WAL projection must show exactly 1 run (no duplicate run dirs), "
            f"got {len(runs)}: {[(r.run_id, r.status) for r in runs]}"
        )
        assert runs[0].run_id == winner.owner_id, (
            f"WAL projection's run_id={runs[0].run_id!r} does not match the "
            f"sole claim winner {winner.owner_id!r}"
        )
        assert runs[0].status == "complete", (
            f"Winner's run must be terminal-complete, got {runs[0].status!r}"
        )

        spans = verifier.list_spans(product=_PRODUCT, chunk_type="span")
        active = [s for s in spans if s.status == "active"]
        assert len(active) == 1, (
            f"Expected exactly 1 active span (no duplicates), got {len(active)}: "
            f"{[(s.key, s.status, (s.meta or {}).get('run_id')) for s in active]}"
        )
        active_meta = active[0].meta or {}
        assert active_meta.get("run_id") == winner.owner_id, (
            f"Active span run_id={active_meta.get('run_id')!r} does not match "
            f"sole winner {winner.owner_id!r}"
        )

        assert verifier.held_claims(product=_PRODUCT) == (), (
            "Expected no leftover claims after winner released; found: "
            f"{verifier.held_claims(product=_PRODUCT)!r}"
        )
    finally:
        verifier.close()


def _verify_single_run_dir_on_disk(tmp_path: Path, winner: _ThreadOutcome) -> None:
    runs_dir = tmp_path / _PRODUCT / ".firecube" / "runs"
    assert runs_dir.is_dir(), f"Expected control-plane runs directory at {runs_dir}, not found"
    run_dirs = sorted(p.name for p in runs_dir.iterdir() if p.is_dir())
    assert run_dirs == [winner.owner_id], (
        f"Expected exactly one run dir on disk for winner {winner.owner_id!r}; "
        f"got {run_dirs!r} (loser must not have written run_started events)"
    )


def _run_contention_scenario(tmp_path: Path, *, mode_a: str, mode_b: str) -> None:
    outcomes, threads = _spawn_contention(tmp_path, mode_a=mode_a, mode_b=mode_b)
    _assert_threads_joined(threads)
    winner = _assert_contention_outcome(outcomes)
    _verify_wal_projection_single_run(tmp_path, winner)
    _verify_single_run_dir_on_disk(tmp_path, winner)


def test_concurrent_mixed_resume_and_force_same_product(tmp_path: Path) -> None:
    """A resume + a force ingestor contend; the claim contract is mode-agnostic.

    The mode is only a label in the WAL meta; no runtime branch reads it, so
    one contention with both labels covers the resume/resume and force/force
    pairings as well.
    """
    _run_contention_scenario(tmp_path, mode_a="resume", mode_b="force")


# Real `firecube ingest` and `firecube zarr preallocate` processes. The child records, in files of
# a shared directory, that it has reached its gate (`<who>.discovering`: inside source discovery,
# past the resume guard, or just before it takes the run admission claim) and that it reached its
# first payload write, a write of a chunk of `data/data` or of the coordinate `data/timestamp`. The
# test reads those files; it never infers either fact from an exit code. `fail_release` makes the
# release of the run admission claim fail, without touching the record, as a stuck heartbeat does.
_CHILD = """\
import functools, importlib, json, re, sys, time
from pathlib import Path
from zarr.storage import LocalStore
from direct_zarr_capable_test_plugin import DirectZarrCapableTestIngestor as Plugin
from firecube.core.controlplane.claims import ClaimHandle
from firecube.core.controlplane.manager import RunAdmission
spec = json.loads(sys.argv[1])
importlib.import_module(spec["module"])  # registers the plugin of the sixteen starts
sync, who = Path(spec["sync"]), spec["who"]

def wait_for(names, timeout, timed_out):
    deadline = time.monotonic() + timeout
    while not all((sync / n).exists() for n in names):
        if time.monotonic() > deadline:
            (sync / timed_out).touch()
            return
        time.sleep(0.02)

def gate(at):
    if spec["gate_at"] == at:
        (sync / f"{who}.discovering").touch()
        wait_for(spec["gate_files"], spec["timeout_s"], f"{who}.gate-timed-out")

real_discover = Plugin.discover_source_files
def discover(self, ctx):
    gate("discovery")
    return real_discover(self, ctx)
Plugin.discover_source_files = discover

real_acquire = RunAdmission.acquire
def acquire(self):
    gate("admission")
    return real_acquire(self)
RunAdmission.acquire = acquire

real_release = ClaimHandle.release
def release(self):
    if spec["fail_release"] and self.info.domain.endswith(":run_admission:all"):
        self._stop.set()
        self._release_timed_out()
    return real_release(self)
ClaimHandle.release = release

real_set = LocalStore.set
@functools.wraps(real_set)
async def hooked_set(self, key, *args, **kwargs):
    if re.fullmatch(r"data/data/c/\\d+/\\d+|data/timestamp/zarr\\.json", key):
        first = not (sync / f"{who}.wrote").exists()
        (sync / f"{who}.wrote").touch()
        if first and spec["hold_for"]:
            wait_for(spec["hold_for"], spec["hold_timeout_s"], f"{who}.hold-timed-out")
    return await real_set(self, key, *args, **kwargs)
LocalStore.set = hooked_set

from firecube.cli.main import cli
cli(spec["args"], prog_name="firecube")
"""

_STORAGE = ["--storage-type", "local", "--storage-driver", "fsspec", "--write-mode", "direct"]
_CHILD_PLUGIN = "direct_zarr_capable_test_plugin"
_CHILD_TIMEOUT_S = 60.0
_HOLD_TIMEOUT_S = 20.0
_ADMISSION = "p:run_admission:all"


_UNIT_PLUGIN = "direct_zarr_capable_ten_slot_unit_plugin"


@register_ingestor(_UNIT_PLUGIN)
class _TenSlotUnitIngestor(DirectZarrCapableTestIngestor):
    """The fixture plugin with a stored unit of ten slots: slot ranges are aligned to units, and sixteen fit in its 200 items."""

    def zarr_schema(self, ctx: PluginContext) -> list[ZarrGroupSpec]:
        def small(array: ZarrArraySpec) -> ZarrArraySpec:
            return replace(array, chunks=(10, 10)) if array.name == "data" else array

        return [
            replace(group, arrays=[small(a) for a in group.arrays])
            for group in super().zarr_schema(ctx)
        ]


def _args(
    command: str,
    store: Path,
    slots: tuple[int, int] | None,
    options: tuple[str, ...] = (),
    plugin: str = _CHILD_PLUGIN,
) -> list[str]:
    """The command line of ``firecube ingest`` of ``slots``, or of ``zarr preallocate``, of ``store``."""
    target = ["--target", store.as_uri(), "--product-name", "p", *_STORAGE]
    if command == "preallocate" or slots is None:
        return ["zarr", "preallocate", plugin, *target]
    args = ["ingest", plugin, "--input-data", "file:///tmp", "--option", "no_progress=true"]
    args += [*target, "--slot-start", str(slots[0]), "--slot-end", str(slots[1])]
    return args + [word for option in options for word in ("--option", option)]


def _start_child(
    store: Path,
    sync: Path,
    who: str,
    slots: tuple[int, int] | None,
    *,
    gate_files: list[str],
    hold_for: Sequence[str] = (),
    options: tuple[str, ...] = (),
    command: str = "ingest",
    gate_at: str = "discovery",
    fail_release: bool = False,
    wait_s: float = _CHILD_TIMEOUT_S,
    plugin: str = _CHILD_PLUGIN,
) -> subprocess.Popen[str]:
    """Start a real ``firecube`` child of ``command`` that runs the hooks of ``_CHILD``.

    At ``gate_at`` (``discovery``: inside source discovery; ``admission``: before it takes the run
    admission claim) it waits until every file of ``gate_files`` exists in ``sync``, at most ``wait_s``.
    At its first payload write it holds until every file of ``hold_for`` exists, at most
    ``_HOLD_TIMEOUT_S``; with none it writes straight on.
    """
    spec = {"sync": str(sync), "who": who, "gate_files": gate_files, "gate_at": gate_at}
    spec |= {"hold_for": list(hold_for), "timeout_s": wait_s, "hold_timeout_s": _HOLD_TIMEOUT_S}
    spec |= {"args": _args(command, store, slots, options, plugin), "fail_release": fail_release}
    spec |= {"module": __name__}
    log = (sync / f"{who}.log").open("w")
    proc = subprocess.Popen(
        [sys.executable, "-c", _CHILD, json.dumps(spec)],
        stdout=log,
        stderr=subprocess.STDOUT,
        text=True,
    )
    log.close()
    return proc


def _reap(procs: Sequence[subprocess.Popen[str]]) -> None:
    for proc in procs:
        proc.kill()
    deadline = time.monotonic() + 10
    while any(proc.poll() is None for proc in procs) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert all(proc.poll() is not None for proc in procs), "a child survived SIGKILL"


def _supervise(
    sync: Path,
    procs: dict[str, subprocess.Popen[str]],
    names: list[str] | None = None,
    wait_s: float = _CHILD_TIMEOUT_S,
) -> None:
    """Mark each exited child with ``<who>.exited`` until ``names`` exist, or all children exited."""
    deadline = time.monotonic() + wait_s * 2
    while True:
        for who, proc in procs.items():
            if proc.poll() is not None:
                (sync / f"{who}.exited").touch()
        if names is None and all(proc.poll() is not None for proc in procs.values()):
            return
        if names is not None and all((sync / name).exists() for name in names):
            return
        if time.monotonic() > deadline:
            _reap(list(procs.values()))
            pytest.fail(
                f"children did not finish in time; files: {sorted(p.name for p in sync.iterdir())}"
            )
        time.sleep(0.02)


def _child_report(
    sync: Path, store: Path, who: str, slots: tuple[int, int] | None
) -> dict[str, object]:
    """What the child ``who`` did; ``slots=None`` is a preallocate, which adds a second run of that kind."""
    runs = [p.name for p in (store / ".firecube/runs").iterdir()]
    if slots is None:
        recorded = sum(name.startswith("preallocate:") for name in runs) > 1
    else:
        recorded = any(name.endswith(f"__slot={slots[0]}-{slots[1]}") for name in runs)
    return {
        "reached_payload_write": (sync / f"{who}.wrote").exists(),
        "has_run_record": recorded,
        "gate_timed_out": (sync / f"{who}.gate-timed-out").exists(),
        "log_tail": (sync / f"{who}.log").read_text()[-600:],
    }


def _preallocated_store(tmp_path: Path, plugin: str = _CHILD_PLUGIN) -> Path:
    store = tmp_path / "cube.zarr"
    done = CliRunner().invoke(cli, _args("preallocate", store, None, plugin=plugin))
    assert done.exit_code == 0, done.output
    return store


@pytest.mark.gate
@pytest.mark.parametrize("options", [(), ("force_reingest=true",)], ids=["plain", "force_reingest"])
def test_two_overlapping_starts_released_together_admit_exactly_one_writer(
    tmp_path: Path, options: tuple[str, ...], subtests: pytest.Subtests
) -> None:
    """Two starts that meet, both past the resume guard before either records its start, never both write.

    The winner holds at its first payload write until the loser has exited, so a loser that is
    admitted anyway reaches its own payload write and shows it.
    """
    ranges = {"a": (0, 200), "b": (100, 300)}
    for repetition in range(5):
        with subtests.test(msg=f"repetition {repetition}"):
            root = tmp_path / f"rep{repetition}"
            sync = root / "sync"
            sync.mkdir(parents=True)
            store = _preallocated_store(root)
            procs = {
                who: _start_child(
                    store,
                    sync,
                    who,
                    slots,
                    gate_files=[f"{'b' if who == 'a' else 'a'}.discovering"],
                    hold_for=[f"{'b' if who == 'a' else 'a'}.exited"],
                    options=options,
                )
                for who, slots in ranges.items()
            }
            _supervise(sync, procs)
            reports = {who: _child_report(sync, store, who, slots) for who, slots in ranges.items()}

            assert not any(r["gate_timed_out"] for r in reports.values()), reports
            assert not list(sync.glob("*.hold-timed-out")), reports
            writers = [who for who, r in reports.items() if r["reached_payload_write"]]
            assert len(writers) == 1, f"writers={writers}: {reports}"
            refused = next(who for who in ranges if who not in writers)
            assert not reports[refused]["has_run_record"], reports
            assert reports[writers[0]]["has_run_record"], reports


@pytest.mark.gate
def test_a_start_whose_overlapping_peer_completes_during_its_discovery_is_refused(
    tmp_path: Path,
    request: pytest.FixtureRequest,
) -> None:
    """A start that passed the resume guard before a peer completed is refused at its own start.

    The completed spans of the peer cover the range of the start, so the start writes nothing.
    """
    sync = tmp_path / "sync"
    sync.mkdir()
    store = _preallocated_store(tmp_path)
    started = _start_child(store, sync, "a", (0, 200), gate_files=["release"])
    request.addfinalizer(lambda: _reap([started]))
    _supervise(sync, {"a": started}, ["a.discovering"])
    peer = _start_child(store, sync, "b", (100, 300), gate_files=[])
    request.addfinalizer(lambda: _reap([peer]))
    assert peer.wait(timeout=_CHILD_TIMEOUT_S * 2) == 0, (sync / "b.log").read_text()
    (sync / "release").touch()
    started.wait(timeout=_CHILD_TIMEOUT_S * 2)

    report = _child_report(sync, store, "a", (0, 200))
    assert not report["gate_timed_out"], report
    assert not report["reached_payload_write"], report
    assert not report["has_run_record"], report
    assert started.returncode != 0, report


@pytest.mark.gate
def test_two_disjoint_starts_released_together_are_both_admitted(
    tmp_path: Path, subtests: pytest.Subtests
) -> None:
    """Two starts that do not meet both pass the guard and write, each while the other is live.

    Each holds at its first payload write until the other has reached its own, so both starts
    are recorded and unfinished at once.
    """
    ranges = {"a": (0, 100), "b": (100, 200)}
    for repetition in range(5):
        with subtests.test(msg=f"repetition {repetition}"):
            root = tmp_path / f"rep{repetition}"
            sync = root / "sync"
            sync.mkdir(parents=True)
            store = _preallocated_store(root)
            peer = {"a": "b", "b": "a"}
            procs = {
                who: _start_child(
                    store, sync, who, slots,
                    gate_files=[f"{peer[who]}.discovering"], hold_for=[f"{peer[who]}.wrote"],
                )
                for who, slots in ranges.items()
            }  # fmt: skip
            _supervise(sync, procs)
            reports = {who: _child_report(sync, store, who, slots) for who, slots in ranges.items()}

            assert not any(r["gate_timed_out"] for r in reports.values()), reports
            assert all(r["reached_payload_write"] and r["has_run_record"] for r in reports.values()), reports  # fmt: skip
            assert not list(sync.glob("*.hold-timed-out")), reports


@pytest.mark.gate
def test_an_ingest_and_a_preallocate_released_together_admit_exactly_one(
    tmp_path: Path, subtests: pytest.Subtests
) -> None:
    """An ingest and a `zarr preallocate` of one product that start together never both write.

    The plugin declares an engine-owned coordinate, so the preallocate takes the claimed branch;
    its window covers every slot, so it meets the ingest. Both wait before the admission claim.
    The winner holds at its first write until the other has exited.
    """
    slots = {"ingest": (0, 100), "preallocate": None}
    for repetition in range(3):
        with subtests.test(msg=f"repetition {repetition}"):
            root = tmp_path / f"rep{repetition}"
            sync = root / "sync"
            sync.mkdir(parents=True)
            store = _preallocated_store(root)
            peer = {"ingest": "preallocate", "preallocate": "ingest"}
            procs = {
                who: _start_child(
                    store, sync, who, slots[who], command=who, gate_at="admission",
                    gate_files=[f"{peer[who]}.discovering"], hold_for=[f"{peer[who]}.exited"],
                )
                for who in slots
            }  # fmt: skip
            _supervise(sync, procs)
            reports = {who: _child_report(sync, store, who, slots[who]) for who in slots}

            assert not any(r["gate_timed_out"] for r in reports.values()), reports
            assert not list(sync.glob("*.hold-timed-out")), reports
            writers = [who for who, r in reports.items() if r["reached_payload_write"]]
            assert len(writers) == 1, f"writers={writers}: {reports}"
            refused = next(who for who in slots if who not in writers)
            assert not reports[refused]["has_run_record"], reports
            assert reports[writers[0]]["has_run_record"], reports


def _claim_domains(store: Path) -> list[str]:
    """The domain of each claim record of ``store``."""
    records = (store / ".firecube/claims").glob("*.json")
    return sorted(json.loads(path.read_text())["domain"] for path in records)


def _age_records(store: Path) -> None:
    """Make every claim heartbeat and attempt marker of ``store`` older than the stale threshold."""
    for directory, key in ((".firecube/claims", "last_heartbeat_at"), (".firecube/attempts", "hb")):
        for path in (store / directory).glob("*.json"):
            path.write_text(json.dumps({**json.loads(path.read_text()), key: 1.0}))


def _ingest_runs(store: Path) -> list[str]:
    return sorted(p.name for p in (store / ".firecube/runs").iterdir() if "__slot=" in p.name)


_CLEAR = ["chunks", "claims", "clear", "--all-stale", "--yes-i-really-mean-it"]
_ABANDON = ["chunks", "runs", "abandon", "--all-stale", "--reason", "killed", "--yes-i-really-mean-it"]  # fmt: skip


@pytest.mark.parametrize(
    ("window", "arm_on", "recovery"),
    [("after_claim", "claim", _CLEAR), ("after_start", "start", _ABANDON)],
    ids=["killed-after-the-admission-claim", "killed-after-the-start-record"],
)
def test_a_start_killed_at_each_step_leaves_a_refusal_that_its_recovery_clears(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    window: str,
    arm_on: str,
    recovery: list[str],
) -> None:
    """A start killed in its admission leaves a false refusal at worst, and its recovery ends it.

    While the claim stands or the marker is fresh, no start and no maintenance command is
    admitted. Records are aged instead of waiting for staleness.
    """
    store = _preallocated_store(tmp_path)
    start = _args("ingest", store, (0, 100))
    killed = run_command(start, window=window, arm_on=arm_on, timeout=_CHILD_TIMEOUT_S * 2)
    assert killed.returncode == KILLED, killed.stderr[-1500:]
    assert _claim_domains(store) == [_ADMISSION]
    runs = _ingest_runs(store)
    assert bool(runs) == (window == "after_start"), runs
    named = runs[0] if runs else _ADMISSION

    monkeypatch.setattr(manager_module, "RUN_ADMISSION_HOLDER_LIMIT_S", 0.3)
    refused = CliRunner().invoke(cli, start)
    consolidated = CliRunner().invoke(cli, ["zarr", "metadata", "consolidate", "--target", store.as_uri()])  # fmt: skip
    for result in (refused, consolidated):
        assert result.exit_code != 0 and named in result.output, result.output
    assert (_claim_domains(store), _ingest_runs(store)) == ([_ADMISSION], runs)

    _age_records(store)
    cleared = CliRunner().invoke(cli, [*recovery, "--target", store.as_uri()])
    assert cleared.exit_code == 0, cleared.output
    assert _claim_domains(store) == [] and attempt_markers(store) == []
    admitted = CliRunner().invoke(cli, start)
    assert admitted.exit_code == 0, admitted.output


def _two_managers(tmp_path: Path) -> tuple[ChunkManager, ChunkManager]:
    for name in ("holder", "waiter"):
        (tmp_path / name).mkdir()
    binding = make_test_binding(tmp_path, product=_PRODUCT)
    return (
        ChunkManager(binding=binding, workspace=tmp_path / "holder"),
        ChunkManager(binding=binding, workspace=tmp_path / "waiter"),
    )


def test_a_held_admission_claim_is_retried_then_refused_naming_its_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A waiting start gives up on one holder after the limit, on a stale claim at once, never on a changing claim."""
    holder, waiter = _two_managers(tmp_path)
    domain = run_admission_domain(_PRODUCT)
    take = lambda owner: holder.acquire_claim(product=_PRODUCT, domain=domain, owner_id=owner)  # noqa: E731

    def wait_for_claim() -> float:
        started = time.monotonic()
        with waiter.run_admission(product=_PRODUCT, owner_id="waiter") as admission:
            admission.acquire()
        return time.monotonic() - started

    monkeypatch.setattr(manager_module, "RUN_ADMISSION_HOLDER_LIMIT_S", 0.5)
    first = take("holder-1")
    try:
        started = time.monotonic()
        with pytest.raises(ClaimConflictError) as refused:
            wait_for_claim()
        assert 0.5 <= time.monotonic() - started < 10
        assert "holder-1" in render(refused.value) and "firecube chunks claims clear" in render(refused.value)  # fmt: skip

        monkeypatch.setattr(manager_module, "RUN_ADMISSION_HOLDER_LIMIT_S", 10.0)
        (record,) = (tmp_path / _PRODUCT / ".firecube/claims").glob("*.json")
        record.write_text(json.dumps({**json.loads(record.read_text()), "last_heartbeat_at": 1.0}))
        started = time.monotonic()
        with pytest.raises(ClaimConflictError):
            wait_for_claim()
        assert time.monotonic() - started < 3, "a stale claim must be refused without waiting out the limit"  # fmt: skip
    finally:
        first.release()

    # Four owners keep the claim 0.4 s each: more than the limit in all, less than it each.
    monkeypatch.setattr(manager_module, "RUN_ADMISSION_HOLDER_LIMIT_S", 0.9)
    current = [take("holder-1")]
    upcoming = ["holder-2", "holder-3", "holder-4"]

    def hand_over_after_read(self, real=ChunkManager.find_claim, **kwargs):
        claim = real(self, **kwargs)
        if self is waiter and claim is not None:  # the waiter has read this holder; hand it on
            time.sleep(0.4)
            current.pop().release()
            if upcoming:
                current.append(take(upcoming.pop(0)))
        return claim

    monkeypatch.setattr(ChunkManager, "find_claim", hand_over_after_read)
    waited: list[float] = []
    waiting = threading.Thread(target=lambda: waited.append(wait_for_claim()), daemon=True)
    waiting.start()
    try:
        waiting.join(timeout=_JOIN_TIMEOUT_S)
        assert waited and waited[0] > 0.9, "the wait did not end, or ended before the last holder"
    finally:
        holder.close()
        waiter.close()


def test_a_failed_release_of_the_admission_claim_fails_the_start_before_any_write(
    tmp_path: Path,
    request: pytest.FixtureRequest,
) -> None:
    """A start whose claim release fails ends `failed` with no number and no marker, and writes nothing.

    The claim stays held; once it is stale the same recovery as after a kill clears it.
    """
    sync = tmp_path / "sync"
    sync.mkdir()
    store = _preallocated_store(tmp_path)
    numbered = len(ledger_entries(store))

    child = _start_child(store, sync, "a", (0, 100), gate_files=[], fail_release=True)
    request.addfinalizer(lambda: _reap([child]))
    assert child.wait(timeout=_CHILD_TIMEOUT_S * 2) != 0, (sync / "a.log").read_text()[-1500:]

    report = _child_report(sync, store, "a", (0, 100))
    assert not report["reached_payload_write"], report
    (run,) = _ingest_runs(store)
    assert json.loads((store / ".firecube/runs" / run / "run.json").read_text())["status"] == "failed"  # fmt: skip
    assert len(ledger_entries(store)) == numbered and attempt_markers(store) == []
    assert _claim_domains(store) == [_ADMISSION]

    _age_records(store)
    cleared = CliRunner().invoke(cli, [*_CLEAR, "--target", store.as_uri()])
    assert cleared.exit_code == 0 and _claim_domains(store) == [], cleared.output
    admitted = CliRunner().invoke(cli, _args("ingest", store, (0, 100)))
    assert admitted.exit_code == 0, admitted.output


@pytest.mark.parametrize(
    ("action", "exit_code"), [("sigint", 130), ("sigterm", 143)], ids=["ctrl-c", "sigterm"]
)
def test_an_interrupt_while_the_admission_claim_is_held_releases_it(
    tmp_path: Path, action: str, exit_code: int
) -> None:
    """Ctrl-C and SIGTERM between the claim and the start record leave no claim and no run, and the next start is admitted."""
    store = _preallocated_store(tmp_path)
    start = _args("ingest", store, (0, 100))

    child = run_command(start, window="after_claim", action=action, arm_on="claim", timeout=_CHILD_TIMEOUT_S * 2)  # fmt: skip

    assert child.returncode == exit_code, child.stderr[-1500:]
    assert _claim_domains(store) == [] and _ingest_runs(store) == []
    admitted = CliRunner().invoke(cli, start)
    assert admitted.exit_code == 0, admitted.output


@pytest.mark.gate
def test_sixteen_disjoint_starts_released_together_are_all_admitted(tmp_path: Path) -> None:
    """Sixteen starts that do not meet, all inside source discovery, are admitted one after the other.

    Each start logs how long it held the admission claim; the hold times are recorded in a file
    of ``tmp_path``, copied to ``$FIRECUBE_TEST_EVIDENCE_DIR`` when it is set (a failed copy only
    warns). No bound on them is asserted.
    """
    wait_s = 240.0
    ranges = {f"s{index:02d}": (index * 10, index * 10 + 10) for index in range(16)}
    sync = tmp_path / "sync"
    sync.mkdir()
    store = _preallocated_store(tmp_path, _UNIT_PLUGIN)
    gate = [f"{who}.discovering" for who in ranges]
    procs = {
        who: _start_child(
            store, sync, who, slots, gate_files=gate, wait_s=wait_s, plugin=_UNIT_PLUGIN
        )
        for who, slots in ranges.items()
    }
    _supervise(sync, procs, wait_s=wait_s)
    reports = {who: _child_report(sync, store, who, slots) for who, slots in ranges.items()}

    assert not any(r["gate_timed_out"] for r in reports.values()), reports
    assert [who for who, r in reports.items() if not r["reached_payload_write"]] == [], reports
    pattern = re.compile(r"admission_hold_s=([0-9.]+)")
    holds = {who: pattern.findall((sync / f"{who}.log").read_text()) for who in ranges}
    assert all(len(found) == 1 for found in holds.values()), holds
    document = {who: float(found[0]) for who, found in holds.items()}
    recorded = tmp_path / "admission-hold-sixteen-starts.json"
    recorded.write_text(json.dumps({"admission_hold_s": document}, indent=2) + "\n")
    assert len(json.loads(recorded.read_text())["admission_hold_s"]) == 16
    if destination := os.environ.get("FIRECUBE_TEST_EVIDENCE_DIR"):
        try:
            Path(destination).mkdir(parents=True, exist_ok=True)
            shutil.copy(recorded, destination)
        except OSError as error:
            warnings.warn(f"the hold times were not copied to {destination}: {error}", stacklevel=1)


def _intercept_admission_create(monkeypatch: pytest.MonkeyPatch, around) -> None:
    """Route each create of an admission claim record through `around(real, uri, data)`."""
    real = conditional.create_if_absent

    def create(uri, data):
        if b"run_admission" not in data:
            return real(uri, data)
        return around(lambda: real(uri, data))

    monkeypatch.setattr(conditional, "create_if_absent", create)


_MANAGER_LOGGER = "firecube.core.controlplane.manager.ChunkManager"


def _admission_holds(caplog: pytest.LogCaptureFixture) -> dict[str, float]:
    return {
        r.getMessage().split("owner=")[1].split()[0]: r.admission_hold_s  # type: ignore[attr-defined]
        for r in caplog.records
        if hasattr(r, "admission_hold_s")
    }


def _start(manager: ChunkManager, owner: str, hold_s: float = 0.0) -> float:
    """Take the admission claim, hold it for `hold_s`, release it; return the record's acquire time."""
    acquired_at = 0.0
    with manager.run_admission(product=_PRODUCT, owner_id=owner) as admission:
        admission.acquire()
        assert admission.handle is not None
        acquired_at = admission.handle.info.acquired_at
        time.sleep(hold_s)
    return acquired_at


def test_the_logged_admission_hold_leaves_out_the_wait_for_the_claims_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A create that waits W on the claims guard, then a hold of H, logs a hold of at least H and under H + W."""
    wait_s, hold_s = 1.0, 0.5
    manager, _ = _two_managers(tmp_path)
    claims = tmp_path / _PRODUCT / ".firecube/claims"
    claims.mkdir(parents=True)
    attempting, held, release = threading.Event(), threading.Event(), threading.Event()

    def hold_guard() -> None:
        with conditional._hold_guard(str(claims), StorageUri.from_local_path(claims / "x.json")):
            held.set()
            release.wait(timeout=30)

    def around(create):
        attempting.set()
        return create()

    _intercept_admission_create(monkeypatch, around)
    guard = threading.Thread(target=hold_guard, daemon=True)
    starter = threading.Thread(target=_start, args=(manager, "run-1", hold_s), daemon=True)
    guard.start()
    try:
        assert held.wait(timeout=10)
        with caplog.at_level(logging.INFO, logger=_MANAGER_LOGGER):
            starter.start()
            assert attempting.wait(timeout=10)
            time.sleep(wait_s)
            release.set()
            starter.join(timeout=_JOIN_TIMEOUT_S)
    finally:
        release.set()
    assert not starter.is_alive()
    logged = _admission_holds(caplog)["run-1"]
    assert hold_s <= logged < hold_s + wait_s, f"logged {logged:.3f} s for a {hold_s} s hold after a {wait_s} s guard wait"  # fmt: skip


def test_the_logged_admission_holds_of_two_starts_add_up_to_at_most_their_wall_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Two starts take the claim in turn; the holds they log never sum to more than the time between the first acquire and the second release."""
    holds = {"first": 0.4, "second": 0.3}
    first_manager, second_manager = _two_managers(tmp_path)
    second_attempting, first_released = threading.Event(), threading.Event()
    times: dict[str, float] = {}

    def around(create):
        if threading.current_thread().name == "second":
            second_attempting.set()
            assert first_released.wait(timeout=20), "the first start never released the claim"
        return create()

    def start(manager: ChunkManager, who: str) -> None:
        times[f"{who}_acquired"] = _start(manager, who, holds[who])
        times[who] = time.time()
        if who == "first":
            first_released.set()

    _intercept_admission_create(monkeypatch, around)
    second = threading.Thread(target=start, args=(second_manager, "second"), name="second", daemon=True)  # fmt: skip
    first = threading.Thread(target=start, args=(first_manager, "first"), name="first", daemon=True)
    with caplog.at_level(logging.INFO, logger=_MANAGER_LOGGER):
        second.start()
        try:
            assert second_attempting.wait(timeout=10)
            first.start()
            first.join(timeout=_JOIN_TIMEOUT_S)
            second.join(timeout=_JOIN_TIMEOUT_S)
        finally:
            first_released.set()
    assert not first.is_alive() and not second.is_alive()
    logged = _admission_holds(caplog)
    assert all(logged[who] >= holds[who] for who in holds), (logged, holds)
    wall = times["second"] - times["first_acquired"]  # from the first record's own acquire time
    assert sum(logged.values()) <= wall, f"holds {logged} add up to more than the {wall:.3f} s wall time"  # fmt: skip


def test_a_start_that_fails_before_its_claim_exists_leaves_the_claim_of_its_run_id_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two scopes of one run id: the one whose create fails before writing must not retire the claim the other wrote."""
    first_manager, second_manager = _two_managers(tmp_path)
    domain = run_admission_domain(_PRODUCT).identifier
    second_attempting, first_written = threading.Event(), threading.Event()
    errors: list[BaseException] = []

    def around(create):
        if threading.current_thread().name == "second":
            second_attempting.set()
            assert first_written.wait(timeout=20), "the first start never wrote its claim"
            raise RuntimeError("the create failed before it wrote anything")
        return create()

    def second_start() -> None:
        try:
            with second_manager.run_admission(product=_PRODUCT, owner_id="run-1") as admission:
                admission.acquire()
        except BaseException as exc:
            errors.append(exc)

    _intercept_admission_create(monkeypatch, around)
    second = threading.Thread(target=second_start, name="second", daemon=True)
    second.start()
    try:
        assert second_attempting.wait(timeout=10)
        with first_manager.run_admission(product=_PRODUCT, owner_id="run-1") as admission:
            admission.acquire()
            assert admission.handle is not None
            first_written.set()
            second.join(timeout=_JOIN_TIMEOUT_S)
            assert not second.is_alive()
            assert [type(e) for e in errors] == [RuntimeError]
            claim = first_manager.find_claim(product=_PRODUCT, domain_id=domain)
            assert claim is not None, "the failed start retired the claim of its run id"
            assert claim.incarnation == admission.handle.info.incarnation
    finally:
        first_written.set()


def test_a_start_that_fails_after_its_claim_exists_retires_its_own_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A create that writes the record and then fails leaves no claim, and the next start takes it at once."""
    failing, successor = _two_managers(tmp_path)
    domain = run_admission_domain(_PRODUCT).identifier
    monkeypatch.setattr(manager_module, "RUN_ADMISSION_HOLDER_LIMIT_S", 0.5)
    failing_now = [True]

    def around(create):
        validator = create()
        if failing_now[0]:
            raise RuntimeError("the create failed after it wrote the record")
        return validator

    _intercept_admission_create(monkeypatch, around)
    with pytest.raises(RuntimeError, match="after it wrote the record"):
        _start(failing, "run-1")
    failing_now[0] = False
    assert successor.find_claim(product=_PRODUCT, domain_id=domain) is None
    _start(successor, "run-2")


def test_the_watchdog_retires_the_claim_of_a_start_whose_handle_returns_too_late(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A record whose handle is not back by the deadline is retired; the start is refused and the next one takes the claim at once."""
    late, successor = _two_managers(tmp_path)
    domain = run_admission_domain(_PRODUCT).identifier
    monkeypatch.setattr(manager_module, "RUN_ADMISSION_LEAK_DEADLINE_S", 0.3)
    monkeypatch.setattr(manager_module, "RUN_ADMISSION_HOLDER_LIMIT_S", 0.5)
    late_now = [True]

    def around(create):
        validator = create()
        if late_now[0]:
            deadline = time.monotonic() + 10
            while successor.find_claim(product=_PRODUCT, domain_id=domain) is not None:
                assert time.monotonic() < deadline, "the watchdog never retired the record"
                time.sleep(0.05)
        return validator

    _intercept_admission_create(monkeypatch, around)
    with pytest.raises(ClaimLostError):
        _start(late, "run-1")
    late_now[0] = False
    assert successor.find_claim(product=_PRODUCT, domain_id=domain) is None
    _start(successor, "run-2")
