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

"""The numbered ledger, its attempt markers and the upgrade to it hold their rules.

This file is new because the ledger (``firecube.core.controlplane._ledger``) is a new module that
no test file covers; the nearest file tests the marker layout that the ledger replaces.

Every row goes through ``ChunkManager`` and reads the stored keys of layout ledger-v1 under
``.firecube/``: ``ledger/<shard>/<n>.json``, ``attempts/<run id>~<attempt>.json`` and
``checkpoint/``. A row that needs a crash runs a child process that exits at a chosen write; a row
that needs an interleaving hooks the storage calls of the process. The ledger module is imported
only inside the interleaving row, never at collection, so the file collects before it exists.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import itertools
import json
import logging
import os
import random
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from functools import partial
from operator import attrgetter
from pathlib import Path
from typing import Any, NamedTuple, cast
from unittest.mock import patch
from urllib.parse import urlparse

import pyarrow as pa
import pytest
import zarr
from click.testing import CliRunner

import firecube
from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.controlplane._checkpoint import read_run_buckets
from firecube.core.controlplane.claims import FilesystemClaimService
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.controlplane.repo import ManifestRepository
from firecube.core.controlplane.types import (
    MAINTENANCE_OP_SCRUB,
    CommitOutcomeUnknownError,
    LayoutUnknownError,
    RunAlreadyTerminalError,
    RunCompletedFirstError,
    WriteDomain,
)
from firecube.core.credentials import Credentials
from firecube.core.errors import (
    ControlPlaneCorruptionError,
    ExclusiveMaintenanceRefusedError,
    FirecubeError,
    ManifestError,
    ProductUnderMaintenanceError,
)
from firecube.core.filesystem import create_filesystem
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.core.filesystem.protocol import PreconditionFailed
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.uri import StorageUri
from firecube.ingestor.runtime.recording import SpanRecorder
from firecube.ingestor.types.context import IngestResult, OutputPaths, ResultMetrics
from firecube.ingestor.types.result_metrics import PipelineMetrics, StorageMetrics
from firecube.maintenance._run import MaintenanceRun, RunRecordFields
from firecube.plugin_sdk import ExecutionParams, GenericParquetIngestor, GenericZarrIngestor
from tests.helpers.maintenance import hold_exclusive_maintenance
from tests.helpers.storage import make_test_binding, make_test_context
from tests.unit._helpers.counting_fs import count_driver_requests
from tests.unit._helpers.stepping_fs import Scheduler, SteppingFilesystem, histories

REPO = Path(__file__).resolve().parents[2]
FIXTURES = REPO / "tests" / "fixtures" / "stores"
PRODUCT = STORE = "store.zarr"  # the name of the fixture stores, so one label fits every row
KILLED = 99
OLD_RUNS = ("run-complete-0", "run-complete-1", "run-complete-2", "run-failed")
CALL = tuple[str, str, str]  # (method, "read" or "write", key relative to .firecube/)
Tap = Callable[[Callable[[str, str, str], None] | None], list[CALL]]

_READS = ("open", "read_bytes", "read_snapshot", "exists", "ls", "find", "info", "hash_object")
_WRITES = ("create_if_absent", "compare_replace", "compare_delete", "rm", "put", "publish_atomic")
_WRITES += ("write_atomic", "replace_atomic")
_BOOT = (
    "import json, sys; from tests.unit.test_controlplane_ledger import child_main; "
    "child_main(json.loads(sys.argv[1]))"
)


def _wrap_storage(
    patcher: Callable[[type, str, Any], None], on_call: Callable[[str, str, str], None]
) -> None:
    """Make every storage call under ``.firecube/`` report ``(method, kind, key)`` before it runs."""
    for cls in (FsspecFilesystem, FsspecAtomicWriter):
        for name in (*_READS, *_WRITES):
            real = getattr(cls, name, None)
            if real is None:
                continue

            def call(
                self: Any, uri: Any, *args: Any, _real: Any = real, _name: str = name, **kw: Any
            ) -> Any:
                found = re.search(r"/\.firecube/(.*)$", str(getattr(uri, "path", uri)))
                mode = (
                    str(args[0]) if args and isinstance(args[0], str) else str(kw.get("mode", "r"))
                )
                writes = _name in _WRITES or (_name == "open" and bool(set(mode) & set("wax+")))
                if found:
                    on_call(_name, "write" if writes else "read", found.group(1))
                return _real(self, uri, *args, **kw)

            patcher(cls, name, call)


@pytest.fixture
def tap(monkeypatch: pytest.MonkeyPatch) -> Tap:
    """Install ``on_call`` on every storage call; the returned list holds every call in order."""

    def install(on_call: Callable[[str, str, str], None] | None = None) -> list[CALL]:
        calls: list[CALL] = []

        def seen(name: str, kind: str, key: str) -> None:
            calls.append((name, kind, key))
            if on_call:
                on_call(name, kind, key)

        _wrap_storage(lambda cls, name, fn: monkeypatch.setattr(cls, name, fn), seen)
        return calls

    return install


def once_before(
    tap: Tap, pattern: str, action: Callable[[str], object]
) -> tuple[list[str], list[CALL]]:
    """Run ``action(key)`` before the first storage call whose ``"<method> <key>"`` matches."""
    fired: list[str] = []

    def on_call(name: str, kind: str, key: str) -> None:
        if not fired and re.search(pattern, f"{name} {key}"):
            fired.append(key)
            action(key)

    return fired, tap(on_call)


def binding_of(parent: Path, s3: dict[str, str] | None = None) -> StorageBinding:
    """The binding of ``parent/store.zarr``, or of the S3 prefix ``s3`` names."""
    if s3 is None:
        return make_test_binding(parent, product=STORE, label=PRODUCT)
    target = urlparse(s3["url"])
    path = f"/{target.path.strip('/')}/{s3['prefix']}/{STORE}"
    keys = Credentials(
        access_key=os.environ["AWS_ACCESS_KEY_ID"], secret_key=os.environ["AWS_SECRET_ACCESS_KEY"]
    )
    config = StorageDriverConfig(
        driver="fsspec",
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL"),
        credentials=keys,
        region=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        path_style=True,
    )
    uri = StorageUri(protocol="s3", authority=target.netloc, path=path)
    identity = ProductIdentity.from_uri(uri, "zarr", product_name=PRODUCT)
    return StorageBinding(identity=identity, driver=config)


def open_manager(parent: Path, s3: dict[str, str] | None = None) -> ChunkManager:
    return ChunkManager(binding=binding_of(parent, s3), workspace=parent)


def start(m: ChunkManager, run_id: str) -> None:
    m.record_run_started(
        product=PRODUCT,
        run_id=run_id,
        output_path="file:///tmp/x",
        output_format="zarr",
        size=1,
        meta={"plugin": "t"},
    )


def finish(m: ChunkManager, run_id: str) -> None:
    m.record_run_terminal(
        product=PRODUCT,
        run_id=run_id,
        output_path="file:///tmp/x",
        output_format="zarr",
        size=1,
        meta={"plugin": "t"},
        status="complete",
    )


def span(m: ChunkManager, run_id: str, group: str, first: int, stop: int) -> None:
    """Record one span of ``run_id`` over the half-open slots ``[first, stop)``."""
    low, high = "2024-01-01T00:00:00", "2024-01-02T00:00:00"
    coverage = SpanCoverage(
        group=group,
        arrays=[f"{group}/v"],
        time_index_ranges=[[first, stop - 1]],
        time_min=low,
        time_max=high,
    )
    meta = {"plugin": "t", "group": group, "time_min": low, "time_max": high}
    m.record_span(
        product=PRODUCT,
        run_id=run_id,
        batch_id="b",
        group=group,
        status="active",
        coverage=coverage,
        meta=meta,
    )


def run(
    m: ChunkManager, run_id: str, group: str | None = None, slots: tuple[int, int] = (0, 10)
) -> None:
    """Start ``run_id``, give it one span over ``slots`` in ``group`` when asked, complete it."""
    start(m, run_id)
    if group:
        span(m, run_id, group, *slots)
    finish(m, run_id)


def commits(m: ChunkManager, worker: int, count: int) -> None:
    """``count`` completed runs of one worker, each over its own slots of group ``g``."""
    for index in range(count):
        first = (worker * count + index) * 3
        run(m, f"w{worker}-{index}", "g", (first, first + 2))


def fc(store: Path) -> Path:
    return store / ".firecube"


def entries(store: Path) -> list[dict[str, Any]]:
    return [json.loads(p.read_text()) for p in sorted(fc(store).glob("ledger/*/*.json"))]


def kinds(store: Path) -> list[tuple[str, str]]:
    return [(e["run_id"], e["kind"]) for e in entries(store)]


def markers(store: Path, run_id: str = "*") -> list[Path]:
    return sorted(fc(store).glob(f"attempts/{run_id}~*.json"))


def marker_doc(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text())


def run_json(store: Path, run_id: str) -> dict[str, Any]:
    return json.loads((fc(store) / "runs" / run_id / "run.json").read_text())


def fill(parent: Path, count: int, tag: str, base_slot: int | None = None) -> None:
    """``count`` completed runs of another writer, as real entries: no entry is written by hand.

    With ``base_slot`` each run covers its own two slots of group ``g`` from there on; without it
    the footprint is empty.
    """
    other = open_manager(parent)
    for index in range(count):
        first = None if base_slot is None else base_slot + 3 * index
        run(
            other,
            f"{tag}{index:04d}",
            "g" if first is not None else None,
            (first or 0, (first or 0) + 2),
        )
    other.close()


def aged(seconds: float) -> Any:
    """Patch the clock ``seconds`` ahead: every heartbeat written so far is that much older."""
    real = time.time
    return patch.object(time, "time", lambda: real() + seconds)


def fixture_store(parent: Path, name: str) -> Path:
    shutil.copytree(FIXTURES / name, parent / STORE)
    return parent / STORE


class Child(NamedTuple):
    returncode: int
    steps: list[list[str]]
    err: str


def launch(
    parent: Path,
    code: str,
    *,
    kill: dict[str, Any] | None = None,
    start_at: float = 0.0,
    s3: dict[str, str] | None = None,
) -> tuple[subprocess.Popen[str], Path]:
    log = parent / f"steps-{uuid.uuid4().hex[:8]}.jsonl"
    spec = {
        "parent": str(parent),
        "code": code,
        "kill": kill,
        "start_at": start_at,
        "log": str(log),
    }
    spec["s3"] = s3  # type: ignore[assignment]
    argv = [sys.executable, "-c", _BOOT, json.dumps(spec)]
    pipes = {"stdout": subprocess.PIPE, "stderr": subprocess.PIPE}
    return subprocess.Popen(argv, cwd=REPO, text=True, **pipes), log  # type: ignore[call-overload]


def reap(job: tuple[subprocess.Popen[str], Path]) -> Child:
    proc, log = job
    _, err = proc.communicate(timeout=300)
    steps = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
    return Child(proc.returncode, steps, err)


def spawn(parent: Path, code: str, **options: Any) -> Child:
    return reap(launch(parent, code, **options))


def child_main(spec: dict[str, Any]) -> None:
    """Run ``spec["code"]`` against a manager; die at the write ``spec["kill"]`` names."""
    kill = spec.get("kill") or {}
    state = {"writes": 0, "armed": False}
    log = open(spec["log"], "a", encoding="utf-8")  # noqa: SIM115

    def on_call(name: str, kind: str, key: str) -> None:
        if kind != "write":
            return
        log.write(json.dumps([name, key]) + "\n")
        log.flush()
        state["writes"] += 1
        if state["armed"] or state["writes"] == kill.get("nth"):
            os._exit(KILLED)
        if kill.get("after") and re.search(kill["after"], f"{name} {key}"):
            state["armed"] = True

    _wrap_storage(setattr, on_call)
    time.sleep(max(0.0, spec["start_at"] - time.time()))
    m = open_manager(Path(spec["parent"]), spec.get("s3"))
    exec(spec["code"], {"T": sys.modules[__name__], "m": m})
    m.close()


def counted(monkeypatch: pytest.MonkeyPatch, root: Path) -> Any:
    """Count the driver calls under ``root`` with both heartbeats pinned, so no clock adds a call."""
    writer = cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__)
    claims = cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__)
    monkeypatch.setitem(writer, "heartbeat_threshold_s", 1e9)
    monkeypatch.setitem(claims, "heartbeat_interval_s", 10**9)
    return count_driver_requests(monkeypatch, FsspecFilesystem, FsspecAtomicWriter, root=root)


def ledger_listings(log: Any) -> list[tuple[str, int]]:
    """``(shard, names)`` for each listing of one ledger shard in ``log``."""
    paths = [path for name, path in log.paths if name in ("ls", "find")]
    found = [(path, len(names)) for path, (_, names) in zip(paths, log.listed, strict=False)]
    return [(m.group(1), n) for path, n in found if (m := re.search(r"/ledger/(\d{8})/?$", path))]


@pytest.fixture(scope="module")
def history(tmp_path_factory: pytest.TempPathFactory) -> Callable[[int, Path], Path]:
    """Copy a store with ``size`` completed runs into a directory; built once per module."""
    root = tmp_path_factory.mktemp("history")
    m = open_manager(root)
    done = 0
    for size in (1010, 1995, 2010):
        for index in range(done, size):
            run(m, f"h{index:04d}")
        done = size
        shutil.copytree(root / STORE, root / f"copy-{size}" / STORE)
    m.close()

    def copy_into(size: int, into: Path) -> Path:
        shutil.copytree(root / f"copy-{size}" / STORE, into / STORE)
        return into / STORE

    return copy_into


# --- numbering, completion, abandon (spec rules 1 to 12) ---------------------------------------------


@pytest.mark.parametrize("answer", ["412", "409"])
def test_a_refused_create_means_the_number_is_taken(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, answer: str
) -> None:
    """A create that another writer won, answered 412 or 409, takes the next number, not the same."""
    m = open_manager(tmp_path)
    run(m, "a")
    real, won = FsspecFilesystem.create_if_absent, []

    def lose(self: Any, uri: Any, data: bytes) -> str:
        if "/ledger/" in uri.path and not won:
            won.append(uri.path)
            run(open_manager(tmp_path), "rival")  # takes the number this create aimed at
            raise FileExistsError(f"{answer} {uri.path}")
        return real(self, uri, data)

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", lose)

    run(m, "b")

    assert won, "no ledger entry was created, so no number was contested"
    assert [(e["n"], e["run_id"]) for e in entries(tmp_path / STORE)] == [
        (1, "a"), (2, "rival"), (3, "b")
    ]  # fmt: skip


def test_a_run_is_complete_by_its_entry_without_run_json(
    tmp_path: Path,
) -> None:
    """A writer that dies after its entry and before run.json leaves a complete run in every question."""
    died = spawn(
        tmp_path, "T.run(m, 'a', 'g', (0, 10))", kill={"after": r"^create_if_absent ledger/"}
    )
    assert died.returncode == KILLED, died.err
    store = tmp_path / STORE
    assert kinds(store) == [("a", "complete")]
    assert run_json(store, "a")["status"] == "started"  # the record has not followed

    reader = open_manager(tmp_path)

    assert reader.read_run(product=PRODUCT, run_id="a").status == "complete"
    assert [s.slot_ranges for s in reader.spans_of_run(product=PRODUCT, run_id="a")] == [((0, 10),)]
    assert reader.slot_coverage(product=PRODUCT) == {"g": ((0, 10),)}


def _assert_no_missed_conflict(parent: Path, run_id: str = "a") -> None:
    store = parent / STORE
    if not fc(store).exists():
        return
    m = open_manager(parent)
    record = fc(store) / "runs" / run_id / "run.json"
    started = record.exists() and json.loads(record.read_text() or "{}").get("status") == "started"
    entry = any(e["run_id"] == run_id and e["kind"] == "complete" for e in entries(store))
    visible = bool(m.spans_of_run(product=PRODUCT, run_id=run_id))
    assert not (started and not (entry or markers(store, run_id))), (
        "started with no marker, no entry"
    )
    assert not (visible and not entry), "spans visible with no entry"
    assert not entry or (
        m.read_run(product=PRODUCT, run_id=run_id).status == "complete" and visible
    )
    m.close()


def test_a_kill_between_any_two_steps_misses_no_conflict(
    tmp_path: Path,
) -> None:
    """The start order and the end order of a run hold under a kill before every write."""
    code = "T.run(m, 'a', 'g', (0, 10))"
    (tmp_path / "probe").mkdir()
    steps = spawn(tmp_path / "probe", code).steps
    keys = [key for _, key in steps]

    def at(pattern: str, last: bool = False) -> int:
        hits = [i for i, key in enumerate(keys) if re.search(pattern, key)]
        assert hits, f"no write to {pattern}: {keys}"
        return hits[-1 if last else 0]

    removal = [
        i
        for i, (name, key) in enumerate(steps)
        if key.startswith("attempts/a~") and name in ("compare_delete", "rm")
    ]
    assert at(r"^schema\.json$") < at(r"^attempts/a~") < at(r"^runs/a/run\.json$") < at(r"^runs/a/events-")  # fmt: skip
    assert at(r"^ledger/") < at(r"^runs/a/run\.json$", last=True) < removal[0]
    for nth in range(1, len(steps) + 1):
        root = tmp_path / f"kill-{nth}"
        root.mkdir()
        assert spawn(root, code, kill={"nth": nth}).returncode == KILLED
        _assert_no_missed_conflict(root)


def test_a_restart_abandons_the_attempt_its_marker_names(
    tmp_path: Path,
) -> None:
    """Two attempts of one run id have one marker each, and the restart tombstones the first."""
    store, first, second = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(first, "a")
    (old,) = markers(store, "a")

    start(second, "a")

    assert len(markers(store, "a")) == 2
    (new,) = [p for p in markers(store, "a") if p != old]
    assert marker_doc(old)["tomb"]
    assert not marker_doc(new)["tomb"]
    abandons = [(e["run_id"], e["attempt"]) for e in entries(store) if e["kind"] == "abandon"]
    assert abandons == [("a", marker_doc(old)["attempt"])]
    assert run_json(store, "a")["attempt"] == marker_doc(new)["attempt"]


@pytest.mark.parametrize("state", ["live", "completed_first"])
def test_an_abandon_tombstones_one_attempt_and_the_first_end_wins(
    tmp_path: Path, state: str
) -> None:
    """An abandon of a live run leaves a tombstone and an entry; one of a finished run changes nothing."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(m, "a")
    span(m, "a", "g", 0, 10)
    (marker,) = markers(store, "a")
    attempt = marker_doc(marker)["attempt"]
    if state == "completed_first":
        finish(m, "a")

    other.abandon_run(product=PRODUCT, run_id="a", reason="r")

    if state == "live":
        assert marker_doc(marker)["tomb"], "the marker stays as a tombstone"
        assert [(e["kind"], e["op"]) for e in entries(store)] == [("abandon", f"abandon:{attempt}")]
        assert other.spans_of_run(product=PRODUCT, run_id="a") == ()
        assert other.read_run(product=PRODUCT, run_id="a").status == "abandoned"
    else:
        assert kinds(store) == [("a", "complete")]
        assert other.read_run(product=PRODUCT, run_id="a").status == "complete"
        assert len(other.spans_of_run(product=PRODUCT, run_id="a")) == 1


@pytest.mark.parametrize("case", ["seen_and_op", "tombstone_refuses", "late_after_h_entries"])
def test_a_completion_checks_its_marker_and_the_window_h(
    tmp_path: Path, tap: Tap, case: str
) -> None:
    """The marker holds seen and op before the create; a tombstone or more than H entries void it."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(m, "a")
    span(m, "a", "g", 0, 10)
    held: list[dict[str, Any]] = []

    def before_create(key: str) -> None:
        held.append(marker_doc(markers(store, "a")[0]))
        if case == "late_after_h_entries":
            fill(
                tmp_path, 1001, "late"
            )  # entries 1 to 1001: the create lands more than H after seen

    if case == "tombstone_refuses":
        other.abandon_run(product=PRODUCT, run_id="a", reason="r")
        assert marker_doc(markers(store, "a")[0])["tomb"], "the abandon left no tombstone"
    fired, _ = once_before(tap, r"^create_if_absent ledger/", before_create)
    if case == "seen_and_op":
        finish(m, "a")
        assert fired, "no ledger entry was created"
        assert held[0]["seen"] == 0 and held[0]["op"] == entries(store)[0]["op"]
        assert not held[0]["tomb"]
        return
    with pytest.raises(Exception):  # noqa: B017
        finish(m, "a")
    assert other.spans_of_run(product=PRODUCT, run_id="a") == ()
    assert other.read_run(product=PRODUCT, run_id="a").status != "complete"


def _lose_to_an_abandon(
    tap: Tap, tmp_path: Path, run_id: str
) -> tuple[ChunkManager, list[CALL], BaseException]:
    """Start ``run_id``; an abandon takes the next number between the completer's check and create."""
    m, other = open_manager(tmp_path), open_manager(tmp_path)
    start(m, run_id)
    span(m, run_id, "g", 0, 10)
    fired, calls = once_before(
        tap,
        r"^create_if_absent ledger/",
        lambda _: other.abandon_run(product=PRODUCT, run_id=run_id, reason="r"),
    )
    with pytest.raises(
        FirecubeError
    ) as caught:  # the family, not one class: spec rule 7 fixes exit 1
        finish(m, run_id)
    assert fired, "no ledger entry was created"
    return m, calls, caught.value


def test_the_completer_reads_back_before_it_writes_run_json(tmp_path: Path, tap: Tap) -> None:
    """After its create the completer reads the ledger before it writes run.json."""
    _, calls, _ = _lose_to_an_abandon(tap, tmp_path, "a")
    created = max(i for i, (name, _, key) in enumerate(calls) if name == "create_if_absent" and key.startswith("ledger/"))  # fmt: skip
    written = next(i for i, (_, kind, key) in enumerate(calls) if i > created and kind == "write" and key == "runs/a/run.json")  # fmt: skip
    assert any(kind == "read" and key.startswith("ledger/") for _, kind, key in calls[created + 1 : written])  # fmt: skip


def test_a_completion_that_loses_to_an_abandon_exits_abandoned(tmp_path: Path, tap: Tap) -> None:
    """A completion that an abandon beat writes run.json abandoned and names the abandon and the rerun."""
    store = tmp_path / STORE
    m, _, error = _lose_to_an_abandon(tap, tmp_path, "void-run")
    assert kinds(store) == [("void-run", "abandon"), ("void-run", "complete")]
    assert run_json(store, "void-run")["status"] == "abandoned"
    assert m.spans_of_run(product=PRODUCT, run_id="void-run") == ()
    text = str(error)
    assert "void-run" in text and re.search(r"abandon", text, re.I), text
    assert re.search(r"firecube |ingest|rerun|run .*again", text, re.I), "no command named: " + text


@pytest.mark.parametrize("marker_state", ["tombstoned", "stale_tombstone"])
def test_the_admission_refuses_on_every_marker_while_it_stays(
    tmp_path: Path, marker_state: str
) -> None:
    """An abandoned run leaves its marker, fresh or stale, and the maintenance admission refuses on it."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(m, "a")
    other.abandon_run(product=PRODUCT, run_id="a", reason="r")
    assert len(markers(store, "a")) == 1, "the abandon removed the marker"

    refused = pytest.raises(ExclusiveMaintenanceRefusedError, match="a")
    hold = hold_exclusive_maintenance(other, PRODUCT, "maint")
    with aged(10_000 if marker_state == "stale_tombstone" else 0), refused, hold:
        pass


@pytest.mark.parametrize(
    ("force_reingest", "refused_create"),
    [(True, False), (True, True), (False, False)],
    ids=["force_reingest", "force_reingest_refused_once", "plain_completion"],
)
def test_only_a_state_dependent_entry_plans_again(
    tmp_path: Path, tap: Tap, force_reingest: bool, refused_create: bool
) -> None:
    """A force_reingest planned at base 1 reads every entry up to its create and replaces what x added.

    The interval is placed right after the writer's first read under ledger/ has returned, which
    shows it entry 1 only, and before its next storage call, whatever that call is and however many
    listings the writer makes: other writers take number 2 (x, touching g slots 0 to 10 as the run
    it replaces does) and number 3 (y, disjoint, group h). Spec rule 9 owes reads of entries base + 1 to
    c - 1 before each create, so entries 2 and 3 must be read before the create that succeeds, not
    before an earlier create at candidate 2 whose interval is empty. The row is satisfiable by a
    single-read writer (refused at 2, relists, reads 2 and 3, creates at 4), by a double-listing
    writer and by a cached-view writer, and by a writer that steps its candidate one at a time and
    reads each entry it loses to. It fails a reader that, after a candidate jump, skips an existing
    interval entry, and a bookkeeping-only retry that leaves x active. With ``refused_create`` a
    rival z takes number 4 at the first create after that, and entry 4 is read after that refused
    create and before the create at 5. A plain completion plans on nothing: no replan, nothing
    replaced. The replan count of a force_reingest has no lower bound: a writer may finish its
    first plan after the interval is placed, and the exact active spans decide.
    """
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    run(m, "a", "g", (0, 10))
    start(m, "f")
    interval = [lambda: run(other, "x", "g", (0, 10)), lambda: run(other, "y", "h", (0, 10))]
    refusal = [lambda: run(other, "z", "k", (0, 10))] if refused_create else []
    busy, done = [False], {"interval": "", "refusal": False, "view": 0}
    mine: list[CALL] = []  # the writer's own storage calls, not the rivals'

    def fire(rivals: list[Callable[[], None]]) -> None:
        busy[0] = True
        try:
            for rival in rivals:
                rival()
        finally:
            busy[0] = False

    def rival_writers(name: str, kind: str, key: str) -> None:
        if busy[0]:
            return
        mine.append((name, kind, key))
        create = name == "create_if_absent" and key.startswith("ledger/")
        before = done["interval"]
        if before == "armed":  # the call after the first ledger read: the view is fixed
            done["interval"] = "placed"
            fire(interval)
        elif not before and kind == "read" and re.match(r"ledger(/|$)", key):
            done["interval"] = "armed"
            done["view"] = len(entries(store))  # what that first read is about to return
        if create and before == "placed" and not done["refusal"]:
            done["refusal"] = True
            fire(refusal)

    tap(rival_writers)
    low, high = "2024-01-01T00:00:00", "2024-01-02T00:00:00"
    cover = SpanCoverage(
        group="g", arrays=["g/v"], time_index_ranges=[[0, 9]], time_min=low, time_max=high
    )
    result = IngestResult(
        outputs=OutputPaths(primary="file:///tmp/x"),
        output_format="zarr",
        metrics=ResultMetrics(
            storage=StorageMetrics(bytes=1), pipeline=PipelineMetrics(coverage=[cover])
        ),
    )

    SpanRecorder(m).register_run(
        result, "f", PRODUCT, {"plugin": "t", "group": "g"}, force_reingest=force_reingest
    )

    assert done["interval"] == "placed", (
        "the completion made no storage call after reading the ledger"
    )
    assert done["view"] == 1, "the writer's first read did not see exactly entry 1"
    numbers = {
        "a": 1,
        "x": 2,
        "y": 3,
        **({"z": 4} if refused_create else {}),
        "f": 4 + refused_create,
    }
    assert {e["run_id"]: e["n"] for e in entries(store)} == numbers
    (entry,) = [e for e in entries(store) if e["run_id"] == "f"]
    runs = "axyzf" if refused_create else "axyf"
    active = {r for r in runs if m.spans_of_run(product=PRODUCT, run_id=r)}
    assert active == (set(runs) - {"a", "x"} if force_reingest else set(runs))
    covered = {"g": ((0, 10),), "h": ((0, 10),), **({"k": ((0, 10),)} if refused_create else {})}
    assert m.slot_coverage(product=PRODUCT) == covered
    if not force_reingest:
        assert entry["replans"] == 0
        return
    creates = [i for i, (name, _, k) in enumerate(mine) if name == "create_if_absent" and k.startswith("ledger/")]  # fmt: skip

    def key(n: int) -> str:
        return f"ledger/00000000/{n:020d}.json"

    def reads(n: int, first: int, end: int) -> list[int]:
        return [i for i in range(first, end) if mine[i][1] == "read" and mine[i][2] == key(n)]

    # The create that succeeded is the one on the stored entry's own key. An earlier create whose
    # candidate had an empty interval (base + 1 to c - 1) owes no reads, so none are required there.
    won = max(i for i in creates if mine[i][2] == key(entry["n"]))
    assert reads(2, 0, won) and reads(3, 0, won), "entries 2 and 3 not read before the create"
    if refused_create:
        refused = max(i for i in creates if mine[i][2] == key(4) and i < won)
        assert entry["n"] == 5, "the create at 4 was not refused"
        assert reads(4, refused + 1, won), "entry 4 was not read before the create at 5"
    # A writer may finish its first plan after the interval is placed (base 3, no replan), so the
    # replan count has no lower bound here: the exact active spans above exclude a retry that
    # only counts.
    assert 1 <= entry["base"] <= entry["n"] - 1


def test_a_removal_planned_again_too_often_records_failed_and_changes_nothing(
    tmp_path: Path, tap: Tap
) -> None:
    """Every create loses to a run on the same slots: past the replan limit the removal gives up."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    run(m, "a", "g", (0, 10))
    target = m.list_spans(product=PRODUCT)[0].key
    rivals, busy = [], [False]

    def rival(name: str, kind: str, key: str) -> None:
        if busy[0] or len(rivals) >= 30 or name != "create_if_absent" or not key.startswith("ledger/"):  # fmt: skip
            return
        busy[0] = True
        run(other, f"x{len(rivals)}", "g", (0, 10))
        rivals.append(key)
        busy[0] = False

    tap(rival)
    with pytest.raises(ManifestError):
        m.mark_chunks_replaced([target], PRODUCT, time.time())

    (removal,) = [p.name for p in (fc(store) / "runs").glob("maintenance-*")]
    assert run_json(store, removal)["status"] == "failed"
    assert markers(store, "maintenance-*") == []
    assert [e["kind"] for e in entries(store) if e["run_id"] == removal] == ["failed"]
    assert "replace" not in {e["kind"] for e in entries(store)}


def test_a_force_reingest_planned_before_a_rival_replaces_its_span(
    tmp_path: Path, tap: Tap
) -> None:
    """A run on the same slots takes the number the force_reingest is about to create."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    run(m, "a", "g", (0, 10))
    start(m, "f")
    fired, _ = once_before(tap, r"^create_if_absent ledger/", lambda _: run(other, "x", "g", (0, 10)))  # fmt: skip
    cover = SpanCoverage(
        group="g",
        arrays=["g/v"],
        time_index_ranges=[[0, 9]],
        time_min="2024-01-01T00:00:00",
        time_max="2024-01-02T00:00:00",
    )
    result = IngestResult(
        outputs=OutputPaths(primary="file:///tmp/x"),
        output_format="zarr",
        metrics=ResultMetrics(
            storage=StorageMetrics(bytes=1), pipeline=PipelineMetrics(coverage=[cover])
        ),
    )

    SpanRecorder(m).register_run(
        result, "f", PRODUCT, {"plugin": "t", "group": "g"}, force_reingest=True
    )

    assert fired, "the rival run was never placed"
    (entry,) = [e for e in entries(store) if e["run_id"] == "f"]
    assert (entry["n"], entry["base"]) == (3, 2), "the entry was not planned on the rival's entry"
    assert entry["replans"] >= 1
    active = {r for r in "axf" if m.spans_of_run(product=PRODUCT, run_id=r)}
    assert active == {"f"}, "the rival's span must be replaced by the force_reingest"


@pytest.mark.parametrize("read_set", [{}, {"g": []}, {"g": [[0, 3]]}])
def test_an_entry_with_an_unknown_footprint_always_touches(
    read_set: dict[str, list[list[int]]],
) -> None:
    """An entry whose footprint is null is read as touching every plan, an empty read set too."""
    from firecube.core.controlplane._ledger import touches_plan
    from firecube.core.controlplane._run_state import parse_ledger_entry

    doc = {"n": 2, "kind": "maintenance", "op": "m:1", "run_id": "other", "footprint": None}

    assert touches_plan(parse_ledger_entry(json.dumps(doc).encode(), n=2), read_set)


@pytest.mark.parametrize("question", ["overlapping", "group"])
def test_a_question_reads_only_the_blocks_of_the_spans_it_touches(
    tmp_path: Path, tap: Tap, question: str
) -> None:
    """After a checkpoint, a question about one group and one slot range reads no other block."""
    m = open_manager(tmp_path)
    # h comes first so that the checkpoint at entry 10 holds the blocks of both groups.
    run(m, "h0", "h", (0, 10))
    run(m, "h1", "h", (1000, 1010))
    for index in range(10):
        run(m, f"g{index}", "g", (index * 300, index * 300 + 10))
    m.close()
    reader = open_manager(tmp_path)
    calls = tap(None)

    if question == "overlapping":
        reader.spans_overlapping(product=PRODUCT, group="g", start=300, end=310)
        allowed = {("g", "00000001")}
    else:
        reader.list_spans(product=PRODUCT, group="h")
        allowed = {("h", "00000000"), ("h", "00000003")}

    blocks = {m.groups() for _, kind, key in calls if (m := re.match(r"checkpoint/blocks/([^/]+)/(\d+)/", key))}  # fmt: skip
    assert blocks and blocks <= allowed, blocks


@pytest.mark.parametrize("fillers", [0, 9, 8], ids=["no_checkpoint", "move_in_the_tail", "move_under_the_checkpoint"])  # fmt: skip
def test_a_span_that_moved_is_answered_at_its_new_slots_only(tmp_path: Path, fillers: int) -> None:
    """A run id reused so that its span moves from slots 0 to 10 to slots 600 to 610 (another block), with or without a checkpoint.

    The entry that moves it misses the slots 0 to 10, so a reader that asks about them folds that
    entry without reading its run: the span it replaced must still not be answered there.
    """
    m = open_manager(tmp_path)
    run(m, "r", "g", (0, 10))
    fill(tmp_path, fillers, "f")  # entries 2 to 9, or 2 to 10 when the checkpoint is written first
    start(m, "r")
    span(m, "r", "g", 600, 610)
    finish(m, "r")
    m.close()
    hint = fc(tmp_path / STORE) / "checkpoint" / "_hint.json"
    assert hint.is_file() == bool(fillers), "the premise: a checkpoint holds the entries around the move"  # fmt: skip
    reader = open_manager(tmp_path)

    old = reader.spans_overlapping(product=PRODUCT, group="g", start=0, end=10)
    new = reader.spans_overlapping(product=PRODUCT, group="g", start=600, end=610)

    assert [s.key for s in old] == [], "the span is still answered at the slots it moved from"
    assert [(s.key, s.slot_ranges) for s in new] == [("span_r_b_g", ((600, 610),))]
    reader.close()


def test_recovery_completes_a_numbered_attempt_or_abandons_it(
    tmp_path: Path,
) -> None:
    """The sweep finishes an attempt found by its op, and abandons one that never numbered."""
    for window, expected in (("after_entry", "complete"), ("before_entry", "abandon")):
        root = tmp_path / window
        root.mkdir()
        after = (
            r"^create_if_absent ledger/"
            if window == "after_entry"
            else r"^compare_replace attempts/"
        )
        assert (
            spawn(root, "T.run(m, 'a', 'g', (0, 10))", kill={"after": after}).returncode == KILLED
        )
        reader, store = open_manager(root), root / STORE

        with aged(4000):
            reader.abandon_stale_runs(product=PRODUCT, reason="r", dry_run=False)

        assert kinds(store) == [("a", expected)], window
        assert run_json(store, "a")["status"] == (
            "complete" if expected == "complete" else "abandoned"
        )
        assert markers(store, "a") == []


def test_the_sweep_recovers_a_died_completion_as_complete_after_more_than_h_later_entries(
    tmp_path: Path,
) -> None:
    """A completion that died before run.json is recovered as complete after 1001 later entries."""
    died = spawn(
        tmp_path, "T.run(m, 'a', 'g', (0, 10))", kill={"after": r"^create_if_absent ledger/"}
    )
    assert died.returncode == KILLED
    store = tmp_path / STORE
    fill(tmp_path, 1001, "later")  # entries 2 to 1002
    # Its marker is fresh and only its own attempt writes its run.json, so no later writer has
    # repaired either: the recovery below is the sweep's, not an earlier writer's.
    assert len(markers(store, "a")) == 1 and run_json(store, "a")["status"] == "started"

    with aged(4000):
        open_manager(tmp_path).abandon_stale_runs(product=PRODUCT, reason="r", dry_run=False)

    assert run_json(store, "a")["status"] == "complete"
    assert [k for k in kinds(store) if k[0] == "a"] == [("a", "complete")]
    assert markers(store, "a") == []


@pytest.mark.parametrize("landed", [True, False])
def test_a_lost_response_is_read_back_by_its_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, landed: bool
) -> None:
    """A create whose response was lost takes one number: the entry with the own token is the own."""
    m, real, lost = open_manager(tmp_path), FsspecFilesystem.create_if_absent, []

    def lose(self: Any, uri: Any, data: bytes) -> str:
        if "/ledger/" in uri.path and not lost:
            lost.append(uri.path)
            if landed:
                real(self, uri, data)
            raise OSError("connection reset")
        return real(self, uri, data)

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", lose)

    run(m, "a")

    assert lost
    store = tmp_path / STORE
    assert kinds(store) == [("a", "complete")]
    assert run_json(store, "a")["status"] == "complete"


def test_a_lost_segment_create_is_read_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A segment create that landed and then raised `OSError` is read back: the run keeps all its spans."""
    m, real, lost = open_manager(tmp_path), FsspecFilesystem.create_if_absent, []

    def lose(self: Any, uri: Any, data: bytes) -> str:
        if re.search(r"/runs/a/events-[^/]+\.jsonl$", uri.path) and not lost:
            lost.append(uri.path)
            real(self, uri, data)
            raise OSError("connection reset")
        return real(self, uri, data)

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", lose)

    start(m, "a")
    for group in ("g", "h", "k"):
        span(m, "a", group, 0, 10)
    finish(m, "a")

    assert lost
    store = tmp_path / STORE
    assert run_json(store, "a")["status"] == "complete"
    assert kinds(store) == [("a", "complete")]
    assert sorted(s.key for s in m.list_spans(product=PRODUCT)) == [
        "span_a_b_g",
        "span_a_b_h",
        "span_a_b_k",
    ]


def test_a_lost_marker_update_is_read_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A commit-marker update that landed and then raised `OSError` leaves the run complete, not failed."""
    m, real, lost = open_manager(tmp_path), FsspecFilesystem.compare_replace, []

    def lose(self: Any, uri: Any, validator: Any, data: bytes) -> Any:
        found = real(self, uri, validator, data)
        if "/attempts/" in uri.path and not lost:
            lost.append(uri.path)
            raise OSError("connection reset")
        return found

    monkeypatch.setattr(FsspecFilesystem, "compare_replace", lose)

    run(m, "a", "g", (0, 10))

    assert lost
    store = tmp_path / STORE
    assert run_json(store, "a")["status"] == "complete"
    assert kinds(store) == [("a", "complete")]


def test_a_lost_segment_create_that_holds_other_bytes_still_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A segment create that raised and left other bytes under the name is not taken for the own."""
    m, real, lost = open_manager(tmp_path), FsspecFilesystem.create_if_absent, []

    def lose(self: Any, uri: Any, data: bytes) -> str:
        if re.search(r"/runs/a/events-[^/]+\.jsonl$", uri.path) and not lost:
            lost.append(uri.path)
            real(self, uri, b'{"someone":"else"}\n')
            raise OSError("connection reset")
        return real(self, uri, data)

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", lose)

    with pytest.raises(OSError, match="connection reset"):
        start(m, "a")

    assert Path(lost[0]).read_bytes() == b'{"someone":"else"}\n'


def test_a_lost_marker_update_that_did_not_land_raises_and_keeps_the_marker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A commit-marker update that raised before it wrote re-raises the error and leaves the marker as it was."""
    m, real, lost = open_manager(tmp_path), FsspecFilesystem.compare_replace, []
    marker_before: dict[str, bytes] = {}

    def lose(self: Any, uri: Any, validator: Any, data: bytes) -> Any:
        if "/attempts/" in uri.path and not lost:
            lost.append(uri.path)
            marker_before[uri.path] = Path(uri.path).read_bytes()
            raise OSError("connection reset")
        return real(self, uri, validator, data)

    monkeypatch.setattr(FsspecFilesystem, "compare_replace", lose)

    with pytest.raises(OSError, match="connection reset"):
        run(m, "a", "g", (0, 10))

    assert lost
    assert Path(lost[0]).read_bytes() == marker_before[lost[0]]


def test_a_lost_segment_create_that_landed_is_covered_by_the_entry_digest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A segment adopted after a lost create is in the entry's digests, so a cut of it reads as damaged."""
    m, real, lost = open_manager(tmp_path), FsspecFilesystem.create_if_absent, []

    def lose(self: Any, uri: Any, data: bytes) -> str:
        # lose the first segment that holds more than one line, so a cut at a line boundary changes it
        if (
            re.search(r"/runs/a/events-[^/]+\.jsonl$", uri.path)
            and data.count(b"\n") > 1
            and not lost
        ):
            lost.append(uri.path)
            real(self, uri, data)
            raise OSError("connection reset")
        return real(self, uri, data)

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", lose)
    start(m, "a")
    for group in ("g", "h", "k"):
        span(m, "a", group, 0, 10)
    finish(m, "a")
    m.close()

    assert lost
    segment = Path(lost[0])
    stored = segment.read_bytes()
    (entry,) = fc(tmp_path / STORE).glob("ledger/*/*.json")
    digests = json.loads(entry.read_text())["run"]["segment_digests"]
    assert digests[segment.name] == {
        "bytes": len(stored),
        "sha256": hashlib.sha256(stored).hexdigest(),
    }
    segment.write_bytes(b"".join(stored.splitlines(keepends=True)[:1]))
    info = open_manager(tmp_path).read_run(product=PRODUCT, run_id="a")
    assert (info.status, info.error) == ("damaged", "unreadable_run_segment")


# --- a frozen segment that changed (the entry of a finished run names its segments) ------------------


def _three_span_run(parent: Path) -> tuple[Path, Path]:
    """Complete run ``a`` with one span in each of groups ``g``, ``h`` and ``k``; return the store and its last segment."""
    m = open_manager(parent)
    start(m, "a")
    for group in ("g", "h", "k"):
        span(m, "a", group, 0, 10)
    finish(m, "a")
    m.close()
    store = parent / STORE
    return store, sorted((fc(store) / "runs" / "a").glob("events-*.jsonl"))[-1]


@pytest.mark.contract
@pytest.mark.parametrize("reader", ["ledger_tail", "checkpoint_writer"])
@pytest.mark.parametrize(
    "keep_lines",
    [
        pytest.param(1, id="cut_after_line_1"),
        pytest.param(2, id="cut_after_line_2"),
        pytest.param(3, id="cut_after_line_3"),
        pytest.param(0, id="cut_to_zero_bytes"),
        pytest.param(None, id="one_byte_changed_length_kept"),
    ],
)
def test_a_frozen_segment_that_changed_is_refused(
    tmp_path: Path, keep_lines: int | None, reader: str
) -> None:
    """A segment of a committed run that was cut or changed raises corruption naming it, and no checkpoint follows."""
    store, segment = _three_span_run(tmp_path)
    raw = segment.read_bytes()
    if keep_lines is None:
        changed = raw.replace(b'"timestamps_written":10', b'"timestamps_written":11', 1)
    else:
        changed = b"".join(raw.splitlines(keepends=True)[:keep_lines])
    assert changed != raw
    segment.write_bytes(changed)
    asks: dict[str, Callable[[ChunkManager], Any]] = {
        "ledger_tail": lambda m: m.list_spans(product=PRODUCT),
        "checkpoint_writer": lambda m: m.write_checkpoint(PRODUCT),
    }
    reader_manager = open_manager(tmp_path)

    with pytest.raises(ControlPlaneCorruptionError, match=re.escape(segment.name)):
        asks[reader](reader_manager)

    assert list(fc(store).glob("checkpoint/manifests/*/*.json")) == []
    assert not (fc(store) / "checkpoint" / "_hint.json").exists()


@pytest.mark.contract
def test_an_entry_without_segment_digests_reads_as_before(tmp_path: Path) -> None:
    """An entry written without the digest key, over a segment cut at a line boundary, reads without error."""
    store, segment = _three_span_run(tmp_path)
    (entry,) = fc(store).glob("ledger/*/*.json")
    document = json.loads(entry.read_text())
    document["run"].pop("segment_digests", None)
    entry.write_text(json.dumps(document))
    segment.write_bytes(b"".join(segment.read_bytes().splitlines(keepends=True)[:2]))
    reader = open_manager(tmp_path)

    found = reader.list_spans(product=PRODUCT)

    assert sorted(s.key for s in found) == ["span_a_b_g", "span_a_b_h"]
    reader.write_checkpoint(PRODUCT)
    assert list(fc(store).glob("checkpoint/manifests/*/*.json"))


@pytest.mark.contract
def test_a_run_whose_segment_was_cut_at_a_line_boundary_reads_as_damaged(tmp_path: Path) -> None:
    """A committed segment cut after a whole line still parses, so only its recorded digest shows the cut."""
    _, segment = _three_span_run(tmp_path)
    segment.write_bytes(b"".join(segment.read_bytes().splitlines(keepends=True)[:2]))

    info = open_manager(tmp_path).read_run(product=PRODUCT, run_id="a")

    assert (info.status, info.error) == ("damaged", "unreadable_run_segment")


@pytest.mark.contract
@pytest.mark.parametrize(
    "digests",
    [
        pytest.param(None, id="null"),
        pytest.param(["not", "an", "object"], id="not_an_object"),
        pytest.param({"events-x.jsonl": "text"}, id="item_not_an_object"),
        pytest.param({"events-x.jsonl": {"sha256": "0" * 64}}, id="item_without_bytes"),
        pytest.param({"events-x.jsonl": {"bytes": 1, "sha256": "0" * 63}}, id="sha256_too_short"),
        pytest.param({"events-x.jsonl": {"bytes": 1, "sha256": "A" * 64}}, id="sha256_uppercase"),
    ],
)
def test_an_entry_with_malformed_segment_digests_is_damaged_not_unchecked(
    tmp_path: Path, digests: object
) -> None:
    """A malformed digest key raises corruption naming the entry instead of reading as an entry without digests."""
    store, _ = _three_span_run(tmp_path)
    (entry,) = fc(store).glob("ledger/*/*.json")
    document = json.loads(entry.read_text())
    document["run"]["segment_digests"] = digests
    entry.write_text(json.dumps(document))

    with pytest.raises(ControlPlaneCorruptionError, match=re.escape(entry.name) + ".*damaged"):
        open_manager(tmp_path).list_spans(product=PRODUCT)


def _start_with_producer(m: ChunkManager) -> None:
    m.record_run_started(
        product=PRODUCT,
        run_id="a",
        output_path="file:///tmp/x",
        output_format="zarr",
        size=1,
        meta={"plugin": "t", "producer": {"plugin": {"name": "t"}}},
    )
    span(m, "a", "g", 0, 10)
    finish(m, "a")


def _cut_after_first_line(raw: bytes) -> bytes:
    return b"".join(raw.splitlines(keepends=True)[:1])


_CONSOLIDATED_AT = "2026-12-22T00:00:00+00:00"


@pytest.mark.contract
@pytest.mark.parametrize("damaged", [False, True], ids=["intact", "changed"])
@pytest.mark.parametrize(
    ("write", "segment_glob", "change", "read", "expected"),
    [
        pytest.param(
            lambda m: (start(m, "a"), span(m, "a", "g", 0, 10), finish(m, "a")),
            "runs/a/events-*-00001.jsonl",
            _cut_after_first_line,
            lambda m: [c.key for c in m.repo.list_chunks(product=PRODUCT, include_replaced=True)],
            ["span_a_b_g"],
            id="history_listing_after_a_cut",
        ),
        pytest.param(
            _start_with_producer,
            "runs/a/events-*-00000.jsonl",
            lambda raw: raw.replace(b'"name":"t"', b'"name":"u"', 1),
            lambda m: m.latest_producer(product=PRODUCT).plugin,
            "t",
            id="latest_producer_after_a_same_length_change",
        ),
        pytest.param(
            lambda m: m.record_time_coord_consolidation(("g",), _CONSOLIDATED_AT),
            "runs/time-coord-consolidation/events-*-00000.jsonl",
            lambda raw: raw.replace(b'["g"]', b'["h"]', 1),
            lambda m: [e.groups for e in m.list_time_coord_consolidations(product=PRODUCT)],
            [("g",)],
            id="time_coord_consolidations_after_a_same_length_change",
        ),
        pytest.param(
            lambda m: (
                start(m, "a"),
                span(m, "a", "g", 0, 10),
                m.record_replacement_committed(
                    product=PRODUCT,
                    run_id="a",
                    replacing_run_id="b",
                    replaced_span_keys=["span_a_b_g"],
                ),
                finish(m, "a"),
            ),
            "runs/a/events-*-00001.jsonl",
            _cut_after_first_line,
            lambda m: m.record_replacement_committed(
                product=PRODUCT,
                run_id="a",
                replacing_run_id="b",
                replaced_span_keys=["span_a_b_g"],
            ),
            None,
            id="replacement_commit_after_a_cut",
        ),
    ],
)
def test_every_reader_of_a_frozen_segment_checks_its_digest(
    tmp_path: Path,
    write: Callable[[ChunkManager], object],
    segment_glob: str,
    change: Callable[[bytes], bytes],
    read: Callable[[ChunkManager], object],
    expected: object,
    damaged: bool,
) -> None:
    """Each read that needs a committed segment raises corruption naming it once its bytes changed, and reads on an intact store."""
    writer = open_manager(tmp_path)
    write(writer)
    writer.close()
    (segment,) = (fc(tmp_path / STORE)).glob(segment_glob)
    if damaged:
        changed = change(segment.read_bytes())
        assert changed != segment.read_bytes()
        segment.write_bytes(changed)
    reader = open_manager(tmp_path)

    if damaged:
        with pytest.raises(ControlPlaneCorruptionError, match=re.escape(segment.name)):
            read(reader)
    else:
        assert read(reader) == expected


# --- reads, listings, upgrade-independent rules (spec rules 16 to 18) ---------------------------------------


def test_an_entry_that_misses_the_slice_is_folded_without_its_run(tmp_path: Path, tap: Tap) -> None:
    """A question about slots 100 to 110 of group g reads the run of no entry whose footprint misses them."""
    m = open_manager(tmp_path)
    for index in range(5):
        run(m, f"miss-h{index}", "h", (index * 10, index * 10 + 10))
    run(m, "miss-g", "g", (0, 10))
    run(m, "hit", "g", (100, 110))
    m.close()
    reader = open_manager(tmp_path)
    calls = tap(None)

    found = reader.spans_overlapping(product=PRODUCT, group="g", start=100, end=110)

    assert [s.meta["run_id"] for s in found if s.meta] == ["hit"]
    assert [key for _, kind, key in calls if kind == "read" and key.startswith("runs/miss-")] == []
    assert any(key.startswith("runs/hit/") for _, _, key in calls)


@pytest.mark.parametrize("case", ["gap_stays", "listing_lags"])
def test_a_gap_ends_the_tail_and_a_lagging_listing_is_listed_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """A listing with entry 4 and no entry 3 is listed again; a gap that stays ends the tail at 2."""
    store, m = tmp_path / STORE, open_manager(tmp_path)
    for index, name in enumerate("abcd"):
        run(m, name, "g", (index * 10, index * 10 + 10))
    m.close()
    third = fc(store) / "ledger/00000000" / f"{3:020d}.json"
    assert third.exists(), "the ledger holds no entry 3"
    lagged: list[str] = []
    if case == "gap_stays":
        third.unlink()
    else:
        for name in ("ls", "find"):
            real = getattr(FsspecFilesystem, name)

            def lag(self: Any, uri: Any, *a: Any, _real: Any = real, **k: Any) -> Any:
                listing = _real(self, uri, *a, **k)
                if re.search(r"/ledger/00000000/?$", uri.path) and not lagged:
                    lagged.append(uri.path)
                    return [e for e in listing if f"{3:020d}" not in str(getattr(e, "path", e))]
                return listing

            monkeypatch.setattr(FsspecFilesystem, name, lag)

    reader = open_manager(tmp_path)
    coverage = reader.slot_coverage(product=PRODUCT)

    if case == "gap_stays":
        assert coverage == {"g": ((0, 20),)}
        run(open_manager(tmp_path), "e", "g", (40, 50))
        assert kinds(store)[2] == ("e", "complete")
    else:
        assert lagged and coverage == {"g": ((0, 40),)}


def test_has_runs_is_true_when_entry_1_is_missing(
    tmp_path: Path,
) -> None:
    """Entries 2 and 3 name numbered runs, so a gap at entry 1 never reads as a store with no run, as spec rule 20 requires."""
    m = open_manager(tmp_path)
    for name in "abc":
        run(m, name, "g")
    m.close()
    (fc(tmp_path / STORE) / "ledger/00000000" / f"{1:020d}.json").unlink()

    with contextlib.closing(open_manager(tmp_path)) as reader:
        assert reader.has_runs(product=PRODUCT)


def test_a_history_read_scope_belongs_to_the_thread_that_opened_it(
    tmp_path: Path,
) -> None:
    """A scope answers at the head its own thread first read, whatever another thread's scope read."""
    m = open_manager(tmp_path)
    run(m, "a", "g")
    opened, written, asked = threading.Event(), threading.Event(), threading.Event()
    runs: dict[str, int] = {}

    def ask() -> int:
        return len(m.list_runs(product=PRODUCT))

    def scoped() -> None:
        with m.history_read_scope():
            runs["first thread, before"] = ask()
            opened.set()
            written.wait(30)
            runs["first thread, after"] = ask()
            asked.set()

    thread = threading.Thread(target=scoped)
    thread.start()
    assert opened.wait(30)
    writer = open_manager(tmp_path)
    run(writer, "b", "g", (20, 30))
    writer.close()
    with m.history_read_scope():  # opened while the first thread's scope is still open
        runs["second thread"] = ask()
        written.set()
        assert asked.wait(30)
    thread.join(30)

    assert runs == {"first thread, before": 1, "first thread, after": 1, "second thread": 2}
    m.close()


QUESTIONS: dict[str, Callable[[ChunkManager], Any]] = {
    "list_spans": lambda m: [(s.key, s.slot_ranges) for s in m.list_spans(product=PRODUCT)],
    "spans_overlapping": lambda m: [
        s.key for s in m.spans_overlapping(product=PRODUCT, group="g", start=0, end=100)
    ],
    "list_spans_of_a_group": lambda m: [s.key for s in m.list_spans(product=PRODUCT, group="g")],
    "list_spans_in_a_time_window": lambda m: [
        s.key
        for s in m.list_spans(
            product=PRODUCT, time_overlaps=("2024-01-01T00:00:00", "2024-01-03T00:00:00")
        )
    ],
    "slot_coverage": lambda m: m.slot_coverage(product=PRODUCT),
    "spans_of_run": lambda m: [s.key for s in m.spans_of_run(product=PRODUCT, run_id="b")],
    "has_active_spans": lambda m: m.has_active_spans(product=PRODUCT, plugin="t"),
    "list_runs": lambda m: [r.run_id for r in m.list_runs(product=PRODUCT)],
}


@pytest.mark.parametrize("checkpointed", [False, True], ids=["by_replay", "through_checkpoint"])
@pytest.mark.parametrize("question", sorted(QUESTIONS))
def test_every_question_in_a_scope_answers_at_the_pinned_head(
    tmp_path: Path, question: str, checkpointed: bool
) -> None:
    """A run another manager completes between two questions of one scope changes neither answer."""
    ask = QUESTIONS[question]
    with (
        contextlib.closing(open_manager(tmp_path)) as writer,
        contextlib.closing(open_manager(tmp_path)) as m,
    ):
        run(writer, "a")
        if checkpointed:
            writer.write_checkpoint(PRODUCT)
        with m.history_read_scope():
            before = ask(m)
            run(writer, "b", "g", (20, 30))
            assert ask(m) == before
        assert ask(m) != before, "the run that b recorded is not visible to this question"


def test_a_scope_pinned_at_a_checkpoint_keeps_its_head_when_the_block_is_lost(
    tmp_path: Path,
) -> None:
    """Replacing the span at the next entry and losing the pinned block leaves the scope's answer as it was."""
    with (
        contextlib.closing(open_manager(tmp_path)) as writer,
        contextlib.closing(open_manager(tmp_path)) as m,
    ):
        run(writer, "one", "g", (0, 10))
        writer.write_checkpoint(PRODUCT)
        with m.history_read_scope():
            pinned = m.spans_overlapping(product=PRODUCT, group="g", start=0, end=10)
            assert [s.slot_ranges for s in pinned] == [((0, 10),)]
            writer.mark_chunks_replaced([pinned[0].key], PRODUCT, time.time())
            for block in fc(tmp_path / STORE).glob("checkpoint/blocks/g/*/*.json.gz"):
                block.unlink()

            after = m.spans_overlapping(product=PRODUCT, group="g", start=0, end=10)

            assert [(s.key, s.slot_ranges) for s in after] == [(pinned[0].key, ((0, 10),))]


def test_a_scope_that_found_no_store_keeps_that_view_when_a_writer_creates_one(
    tmp_path: Path,
) -> None:
    """A scope opened on a product with no `schema.json` still finds no run after a writer creates the store."""
    with (
        contextlib.closing(open_manager(tmp_path)) as writer,
        contextlib.closing(open_manager(tmp_path)) as m,
    ):
        with m.history_read_scope():
            assert not m.has_runs(product=PRODUCT)
            run(writer, "a", "g")
            assert not m.has_runs(product=PRODUCT)
        assert m.has_runs(product=PRODUCT)


def test_a_commit_lists_only_the_newest_shard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, history: Callable[[int, Path], Path]
) -> None:
    """At 1010 and at 2010 prior runs one commit lists the same names, of its own shard only."""
    listed: dict[int, int] = {}
    for size in (1010, 2010):
        home = tmp_path / str(size)
        home.mkdir()
        history(size, home)
        log = counted(monkeypatch, home)
        m = open_manager(home)
        log.clear()
        run(m, "probe")
        m.close()
        shards = ledger_listings(log)
        assert shards, "the commit listed no ledger shard"
        assert {shard for shard, _ in shards} == {f"{size // 1000:08d}"}, shards
        assert all(names <= 1000 for _, names in shards)
        listed[size] = sum(names for _, names in shards)
    assert listed[1010] == listed[2010], listed


def test_a_tail_across_a_shard_boundary_lists_two_shards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, history: Callable[[int, Path], Path]
) -> None:
    """A tail from entry 1991 to 2003 lists at most 2 x 1000 names and no shard before the checkpoint's."""
    history(1995, tmp_path)
    # Entry 2000 would make its writer publish a checkpoint at 2000 and cut the tail short. The
    # public surface has no switch for that, so the writer of 2000 is killed after its entry and
    # before its checkpoint (the fault case of the bounds table); 2001 to 2003 are written after.
    five = "for i in range(5): T.run(m, f'tail{i:04d}', 'g', (10000 + 3 * i, 10002 + 3 * i))"
    cut = r"^create_if_absent ledger/00000002/0*2000\.json$"
    assert spawn(tmp_path, five, kill={"after": cut}).returncode == KILLED
    assert (fc(tmp_path / STORE) / "ledger/00000002" / f"{2000:020d}.json").exists()
    fill(tmp_path, 3, "tail5", base_slot=10_015)
    log = counted(monkeypatch, tmp_path)
    reader = open_manager(tmp_path)
    log.clear()

    coverage = reader.slot_coverage(product=PRODUCT)

    assert coverage == {"g": tuple((10_000 + 3 * i, 10_002 + 3 * i) for i in range(8))}
    shards = ledger_listings(log)
    assert {shard for shard, _ in shards} == {"00000001", "00000002"}, shards
    assert sum(names for _, names in shards) <= 2000, shards


# --- upgrade (spec rule 19 and the upgrade rows) -----------------------------------------------------


def test_the_upgrade_swaps_schema_json_by_compare_and_swap(tmp_path: Path, tap: Tap) -> None:
    """Another upgrader's schema.json written before the swap is kept, and the swap is not an error."""
    store = fixture_store(tmp_path, "v018-minimal")
    other = {"schema_version": "v3", "layout": "ledger-v1", "created_at": 1, "by": "other"}

    def finish_elsewhere(_: str) -> None:
        (fc(store) / "schema.json").write_text(json.dumps(other))

    fired, _ = once_before(tap, r"^compare_replace schema\.json$", finish_elsewhere)

    run(open_manager(tmp_path), "new", "grp", (30, 40))

    assert fired, "the upgrade never swapped schema.json"
    assert json.loads((fc(store) / "schema.json").read_text()) == other


def _first_ingest_of_an_old_store(
    tmp_path: Path, name: str, ended: set[str], last: tuple[int, int]
) -> tuple[Path, Any]:
    """Run one ingest on a copy of fixture ``name``; check what both old layouts share."""
    store = fixture_store(tmp_path, name)
    docs = {rid: run_json(store, rid) for rid in ended}
    order = sorted(ended, key=lambda rid: (docs[rid]["completed_at"], rid))
    m = open_manager(tmp_path)

    run(m, "new", "grp", (30, 40))

    doc = json.loads((fc(store) / "schema.json").read_text())
    assert (doc["schema_version"], doc["layout"]) == ("v3", "ledger-v1")
    assert [rid for rid, _ in kinds(store)] == [*order, "ledger-upgrade", "new"]
    assert [e["op"] for e in entries(store)][: len(order)] == [f"upgrade:{rid}" for rid in order]
    assert m.has_runs(product=PRODUCT)
    assert len(markers(store, "run-started")) == 1
    assert "run-started" in [r.run_id for r in m.unfinished_runs(product=PRODUCT).runs]
    assert m.slot_coverage(product=PRODUCT)["grp"][-1] == last
    return store, m


def test_first_ingest_of_a_v018_store_numbers_each_ended_run_once_and_keeps_coverage_and_failed_status(
    tmp_path: Path,
) -> None:
    """Every ended run of a v0.1.8 store is numbered once, its failed run still counts as a run."""
    _, m = _first_ingest_of_an_old_store(tmp_path, "v018-minimal", set(OLD_RUNS), (0, 40))
    assert m.slot_coverage(product=PRODUCT) == {"grp": ((0, 40),)}
    assert [r.status for r in m.list_runs(product=PRODUCT) if r.run_id == "run-failed"] == [
        "failed"
    ]


def test_first_ingest_of_a_branch_store_numbers_ended_runs_once_and_removes_the_old_layout_directories(
    tmp_path: Path,
) -> None:
    """Ended runs of a pre-ledger store of this branch are numbered once; active/ and compact/ go."""
    ended = {"run-complete", "run-failed", "run-abandoned"}
    store, _ = _first_ingest_of_an_old_store(tmp_path, "branch-layout", ended, (30, 40))
    assert len(markers(store, "run-damaged")) == 1
    assert not (fc(store) / "active").exists() and not (fc(store) / "compact").exists()


def _upgraded_state(store: Path) -> dict[str, Any]:
    keep = {*OLD_RUNS, "ledger-upgrade"}
    return {
        "schema": json.loads((fc(store) / "schema.json").read_text())["layout"],
        "numbered": [
            (e["run_id"], e["kind"], e["op"]) for e in entries(store) if e["run_id"] in keep
        ],
        "markers": sorted(p.name.split("~")[0] for p in markers(store, "run-started")),
        "old_dirs": [(fc(store) / d).exists() for d in ("active", "compact")],
    }


def test_a_kill_between_steps_leaves_the_same_upgrade(
    tmp_path: Path,
) -> None:
    """A kill before the first write of each upgrade step leaves a store the next writer upgrades alike."""
    code = "T.run(m, 'w1', 'grp', (30, 40))"
    reference = tmp_path / "reference"
    reference.mkdir()
    fixture_store(reference, "v018-minimal")
    steps = spawn(reference, code).steps
    run(open_manager(reference), "w2", "grp", (50, 60))
    pattern = re.compile(
        r"^(ledger|attempts|checkpoint|active|compact|runs/ledger-upgrade|runs/w1|schema\.json)"
    )
    groups = [found.group(1) if (found := pattern.match(key)) else key for _, key in steps]
    cuts = [i + 1 for i, group in enumerate(groups) if i == 0 or group != groups[i - 1]]
    assert len(cuts) >= 5, groups
    for nth in cuts:
        root = tmp_path / f"cut-{nth}"
        root.mkdir()
        store = fixture_store(root, "v018-minimal")
        assert spawn(root, code, kill={"nth": nth}).returncode == KILLED
        run(open_manager(root), "w2", "grp", (50, 60))
        assert _upgraded_state(store) == _upgraded_state(reference / STORE), (nth, groups[nth - 1])
        assert [k for k in kinds(store) if k[0] == "w2"] == [("w2", "complete")]


@pytest.mark.concurrency
def test_twelve_upgraders_number_every_run_once(
    tmp_path: Path,
) -> None:
    """Twelve processes that start at once on a v0.1.8 store leave the fold of one upgrader."""
    store = fixture_store(tmp_path, "v018-minimal")
    go = time.time() + 3
    jobs = [launch(tmp_path, f"T.run(m, 'c{i}', 'grp', ({30 + i * 10}, {40 + i * 10}))", start_at=go) for i in range(12)]  # fmt: skip
    assert [reap(job).returncode for job in jobs] == [0] * 12
    single = tmp_path / "single"
    single.mkdir()
    one = open_manager(single)
    fixture_store(single, "v018-minimal")
    for i in range(12):
        run(one, f"c{i}", "grp", (30 + i * 10, 40 + i * 10))

    ids = [rid for rid, _ in kinds(store)]
    assert sorted(ids) == sorted([*OLD_RUNS, "ledger-upgrade", *(f"c{i}" for i in range(12))])
    reader = open_manager(tmp_path)
    states = lambda m: {r.run_id: r.status for r in m.list_runs(product=PRODUCT)}  # noqa: E731
    assert states(reader) == states(one)
    assert reader.slot_coverage(product=PRODUCT) == one.slot_coverage(product=PRODUCT)


def test_an_upgrader_that_scans_late_numbers_nothing_more(tmp_path: Path, tap: Tap) -> None:
    """An upgrader that lists runs/ after another upgrader finished and a new run completed stops."""
    store = fixture_store(tmp_path, "v018-minimal")
    elsewhere = open_manager(tmp_path)
    fired, _ = once_before(tap, r"^(ls|find) runs$", lambda _: run(elsewhere, "x", "grp", (30, 40)))

    run(open_manager(tmp_path), "y", "grp", (40, 50))

    assert fired, "the upgrader never listed runs/"
    ids = [rid for rid, _ in kinds(store)]
    assert sorted(ids) == sorted([*OLD_RUNS, "ledger-upgrade", "x", "y"]), ids


def test_a_late_upgrader_writes_removes_and_numbers_nothing(tmp_path: Path, tap: Tap) -> None:
    """An upgrader that scanned before another finished writes no marker, no second fence, removes nothing."""
    store = fixture_store(tmp_path, "v018-minimal")
    elsewhere, numbering, seen_schema = open_manager(tmp_path), [], []
    after: list[int] = []

    def another_upgrader_finishes() -> None:
        run(elsewhere, "z", "grp", (50, 60))  # upgrades the store to its end
        elsewhere.abandon_run(product=PRODUCT, run_id="run-started", reason="r")
        for marker in markers(store, "run-started"):
            marker.unlink()  # the sweep has retired the abandoned attempt
        for old in ("active", "compact"):
            (fc(store) / old).mkdir(exist_ok=True)
            (fc(store) / old / "sentinel").write_text("x")

    def on_call(name: str, kind: str, key: str) -> None:
        numbering.append(name == "create_if_absent" and key.startswith("ledger/"))
        reread = name in ("open", "read_bytes", "read_snapshot") and key == "schema.json"
        if reread and any(numbering) and not seen_schema:
            seen_schema.append(key)  # the second read of schema.json, after step 3 began
            another_upgrader_finishes()
            after.append(len(calls))

    calls = tap(on_call)

    run(open_manager(tmp_path), "w1", "grp", (30, 40))

    assert after, "the upgrader never read schema.json again after it began to number"
    late = [(name, key) for name, kind, key in calls[after[0] :] if kind == "write"]
    forbidden = r"^(attempts/run-started~|active|compact|runs/ledger-upgrade)"
    assert [key for _, key in late if re.match(forbidden, key)] == []
    assert [rid for rid, _ in kinds(store)].count("ledger-upgrade") == 1
    assert markers(store, "run-started") == []
    assert all((fc(store) / old / "sentinel").exists() for old in ("active", "compact"))


def test_two_writers_on_an_empty_target_start_no_upgrade(
    tmp_path: Path,
) -> None:
    """Two writers that start at once on an empty target both leave schema.json v3 and no upgrade fence."""
    go = time.time() + 2
    jobs = [launch(tmp_path, f"T.run(m, 'f{i}', 'g', ({i * 10}, {i * 10 + 10}))", start_at=go) for i in range(2)]  # fmt: skip
    assert [reap(job).returncode for job in jobs] == [0, 0]
    store = tmp_path / STORE
    doc = json.loads((fc(store) / "schema.json").read_text())
    assert (doc["schema_version"], doc["layout"]) == ("v3", "ledger-v1")
    assert sorted(rid for rid, _ in kinds(store)) == ["f0", "f1"]
    assert not (fc(store) / "runs" / "ledger-upgrade").exists()


@pytest.mark.parametrize(
    ("schema", "named"),
    [
        (json.dumps({"schema_version": "v9", "layout": "ledger-v9", "created_at": 0}), "ledger-v9"),
        # A damaged document names no layout, so it is not the old one.
        ("{not json", "schema.json"),
    ],
    ids=["unknown", "damaged"],
)
@pytest.mark.parametrize(
    "command",
    [
        *("ingest", "preallocate", "consolidate", "delete", "compact"),
        *("snapshot", "snapshot-inventory", "multires"),
        *("snapshot-dry", "snapshot-inventory-dry", "multires-dry"),
    ],
)
def test_a_writer_refuses_a_layout_it_does_not_know(
    tmp_path: Path, command: str, schema: str, named: str
) -> None:
    """Every writing entry point exits 1, names the layout and leaves every byte of the target as it was.

    A dry run writes nothing and so needs no layout: it exits 0 and leaves every byte as it was.
    """
    import numpy as np
    import xarray as xr

    plugin, store = "direct_zarr_capable_test_plugin", tmp_path / "cube.zarr"
    uri = store.as_uri()
    flags = ["--target", uri, "--product-name", "p", "--storage-type", "local"]
    flags += ["--storage-driver", "fsspec", "--write-mode", "direct"]
    ingest = ["ingest", plugin, "--input-data", "file:///tmp", "--option", "no_progress=true"]
    # The chunks of the fixture plugin are 100 slots long, so every slot range here is aligned.
    for first in (
        ["zarr", "preallocate", plugin],
        [*ingest, "--slot-start", "0", "--slot-end", "100"],
    ):
        prepared = CliRunner().invoke(cli, [*first, *flags])
        assert prepared.exit_code == 0, prepared.output
    # A gridded group that multires can reduce.
    grid = xr.Dataset({"v": (["lat", "lon"], np.ones((4, 4)))}, coords={"lat": range(4), "lon": range(4)})  # fmt: skip
    grid.to_zarr(store, group="geo", mode="a", zarr_format=3, consolidated=False)
    # A stale consolidated image, so that a refresh has a document to write.
    zarr.consolidate_metadata(str(store))
    zarr.open_array(str(store / "data" / "data"), mode="r+").attrs["note"] = "after the image"
    (store / ".firecube" / "schema.json").write_text(schema)
    multires = ["zarr", "multires", "--group", "geo", "--resolutions", "2"]
    argv = {
        "ingest": [*ingest, *flags, "--slot-start", "100", "--slot-end", "200"],
        "preallocate": ["zarr", "preallocate", plugin, *flags],
        "consolidate": ["zarr", "metadata", "consolidate", "--target", uri],
        "delete": ["chunks", "delete", "--target", uri, "--yes-i-really-mean-it"],
        "compact": ["chunks", "compact", "rebuild", "--target", uri],
        "snapshot": ["snapshot", "take", "--target", uri],
        "snapshot-inventory": ["snapshot", "take", "--inventory", "--target", uri],
        "multires": [*multires, "--target", uri],
        "snapshot-dry": ["snapshot", "take", "--dry-run", "--target", uri],
        "snapshot-inventory-dry": ["snapshot", "take", "--inventory", "--dry-run", "--target", uri],
        "multires-dry": [*multires, "--dry-run", "--target", uri],
    }[command]
    before = {p: p.read_bytes() for p in store.rglob("*") if p.is_file()}

    result = CliRunner().invoke(cli, argv)

    if command.endswith("-dry"):
        assert result.exit_code == 0, result.output
    else:
        assert result.exit_code == 1 and named in result.output, result.output
    assert {p: p.read_bytes() for p in store.rglob("*") if p.is_file()} == before


@pytest.mark.parametrize(
    "call", ["blob", "journal", "inventory", "release", "current"],
)  # fmt: skip
def test_a_control_plane_writer_refuses_a_layout_it_does_not_know(
    tmp_path: Path, call: str
) -> None:
    """A blob, journal, inventory or release write names the layout and changes no byte of the store.

    The layout changes while the maintenance run holds its claim, so the manager that writes
    meets it at its first write; a release write passes the claim check first.
    """
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.controlplane.types import Inventory, InventoryObject

    store = tmp_path / STORE
    holder = open_manager(tmp_path)
    run(holder, "a", "g", (0, 10))
    release = StoredRelease("1.0", 0.0, "copied", "s" * 64, "i" * 64, None, (), None, "maint")
    objects = (InventoryObject(key="zarr.json", size=1, digest="sha256:" + "0" * 64),)
    writes = {
        "blob": lambda m: m.write_metadata_blob(PRODUCT, b"payload"),
        "journal": lambda m: m.write_run_journal(PRODUCT, "journal-run", b"{}"),
        "inventory": lambda m: m.write_inventory(
            PRODUCT, Inventory(kind="digest", objects=objects)
        ),
        "release": lambda m: m.create_release(PRODUCT, release),
        "current": lambda m: m.publish_current_release(PRODUCT, "1.0", run_id="maint"),
    }
    with hold_exclusive_maintenance(holder, PRODUCT, "maint"):
        doc = {"schema_version": "v9", "layout": "ledger-v9", "created_at": 0}
        (fc(store) / "schema.json").write_text(json.dumps(doc))

        def tree() -> dict[Path, bytes]:  # the claim's own heartbeat rewrites claims/
            return {
                p: p.read_bytes()
                for p in store.rglob("*")
                if p.is_file() and "claims" not in p.parts
            }

        before = tree()
        writer = open_manager(tmp_path)

        with pytest.raises(ManifestError, match="ledger-v9"):
            writes[call](writer)

        assert tree() == before


@pytest.mark.parametrize(
    ("schema", "named"),
    [
        (json.dumps({"schema_version": "v9", "layout": "ledger-v9", "created_at": 0}), "ledger-v9"),
        ("{not json", "schema.json"),
    ],
    ids=["unknown", "damaged"],
)
@pytest.mark.contract
@pytest.mark.parametrize("copy", ["ledger", "legacy"])
def test_a_reader_refuses_a_layout_it_does_not_know(
    tmp_path: Path, copy: str, schema: str, named: str
) -> None:
    """A read through the product's records and `chunks runs list` refuse; neither guesses a layout."""
    if copy == "legacy":
        store = fixture_store(tmp_path, "v018-minimal")
    else:
        store = tmp_path / STORE
        m = open_manager(tmp_path)
        run(m, "a", "g", (0, 10))
        m.close()
    (fc(store) / "schema.json").write_text(schema)

    with (
        firecube.open_product(store.as_uri(), format="zarr", require_label=False) as product,
        pytest.raises(LayoutUnknownError),
    ):
        product.records.list_runs()
    result = CliRunner().invoke(cli, ["chunks", "runs", "list", "--target", store.as_uri()])

    assert result.exit_code == 1 and named in result.output, result.output


@pytest.mark.contract
@pytest.mark.parametrize("read", ["compact_status", "claims_list", "held_claims"])
def test_a_checkpoint_or_claims_read_refuses_a_layout_it_does_not_know(
    tmp_path: Path, read: str
) -> None:
    """`chunks compact status`, `chunks claims list` and `held_claims` refuse a store with a checkpoint."""
    store = tmp_path / STORE
    m = open_manager(tmp_path)
    run(m, "a", "g", (0, 10))
    m.write_checkpoint(PRODUCT)
    m.close()
    doc = {"schema_version": "v9", "layout": "ledger-v9", "created_at": 0}
    (fc(store) / "schema.json").write_text(json.dumps(doc))
    argv = {
        "compact_status": ["chunks", "compact", "status", "--target", store.as_uri()],
        "claims_list": ["chunks", "claims", "list", "--target", store.as_uri()],
    }

    if read == "held_claims":
        with (
            firecube.open_product(store.as_uri(), format="zarr", require_label=False) as product,
            pytest.raises(LayoutUnknownError),
        ):
            product.records.held_claims()
    else:
        result = CliRunner().invoke(cli, argv[read])
        assert result.exit_code == 1 and "ledger-v9" in result.output, result.output


@pytest.mark.contract
@pytest.mark.parametrize(
    ("copy", "expected"),
    [
        pytest.param("legacy", sorted([*OLD_RUNS, "run-started"]), id="v018_minimal"),
        pytest.param("ledger", ["a"], id="ledger"),
        pytest.param("fresh", [], id="no_schema_json"),
    ],
)
def test_a_reader_reads_known_and_fresh_layouts_as_before(
    tmp_path: Path, copy: str, expected: list[str]
) -> None:
    """The old layout, the ledger layout and a store with no `schema.json` list their runs and exit 0."""
    if copy == "legacy":
        store = fixture_store(tmp_path, "v018-minimal")
    else:
        store = tmp_path / STORE
        if copy == "fresh":  # a labelled product that has never recorded a run
            fc(store).mkdir(parents=True)
            (fc(store) / "product.json").write_text(json.dumps({"product": PRODUCT}))
        if copy == "ledger":
            m = open_manager(tmp_path)
            run(m, "a", "g", (0, 10))
            m.close()

    with firecube.open_product(store.as_uri(), format="zarr", require_label=False) as product:
        listed = sorted(r.run_id for r in product.records.list_runs())
    result = CliRunner().invoke(cli, ["chunks", "runs", "list", "--target", store.as_uri()])

    assert listed == expected
    assert result.exit_code == 0, result.output


def test_the_run_listing_of_an_upgraded_v018_store_has_the_rows_of_the_old_layout_listing(
    tmp_path: Path,
) -> None:
    """After the upgrade and a checkpoint, each run the old layout listed has the same row."""

    def rows(m: ChunkManager) -> list[tuple[Any, ...]]:
        row = attrgetter(
            "run_id", "status", "started_at", "updated_at", "completed_at", "events", "parts",
            "error", "slot_range", "slot_group", "timestamps_skipped",
        )  # fmt: skip
        return sorted(row(r) for r in m.list_runs(product=PRODUCT) if r.run_id in OLD_RUNS)

    store = fixture_store(tmp_path, "v018-minimal")
    old = rows(open_manager(tmp_path))
    m = open_manager(tmp_path)
    run(m, "new", "grp", (30, 40))
    m.abandon_run(product=PRODUCT, run_id="run-started", reason="r")
    for marker in markers(store, "run-started"):
        marker.unlink()
    m.write_checkpoint(PRODUCT)

    upgraded = rows(open_manager(tmp_path))

    assert [row[0] for row in old] == sorted(OLD_RUNS)
    assert upgraded == old
    assert (fc(store) / "checkpoint" / "_hint.json").is_file()


def test_the_first_maintenance_run_on_a_v2_store_scans_runs_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The admission of a maintenance run on a v0.1.8 store lists runs/ once, and upgrades the store."""
    store = fixture_store(tmp_path, "v018-minimal")
    log = counted(monkeypatch, tmp_path)
    m = open_manager(tmp_path)

    with (
        contextlib.suppress(ExclusiveMaintenanceRefusedError),
        hold_exclusive_maintenance(m, PRODUCT, "maint"),
    ):
        pass

    scans = [p for name, p in log.paths if name in ("ls", "find") and re.search(r"/\.firecube/runs/?$", p)]  # fmt: skip
    assert len(scans) == 1, scans
    assert json.loads((fc(store) / "schema.json").read_text())["layout"] == "ledger-v1"


def test_documents_before_and_after_an_upgrade_skip_schema_json(
    tmp_path: Path,
) -> None:
    """A metadata capture names the same documents before and after an upgrade; no inventory lists schema.json."""
    fixture_store(tmp_path, "branch-layout")
    m = open_manager(tmp_path)
    paths = lambda: [d.path for d in m.enumerate_metadata_documents(PRODUCT)]  # noqa: E731
    objects = lambda: [o.key for o in m.take_digest_inventory(PRODUCT).objects]  # noqa: E731
    before = (paths(), objects())

    run(m, "new", "grp", (30, 40))

    after = (paths(), objects())
    assert [n for names in (*before, *after) for n in names if n.endswith("schema.json")] == []
    assert after[0] == before[0], (before[0], after[0])


def _v018_run(store: Path, source: str, run_id: str, *edits: tuple[str, str]) -> None:
    """Copy the fixture run ``source`` as ``run_id`` with text ``edits``; its times follow the others."""
    runs = fc(store) / "runs"
    shutil.copytree(runs / source, runs / run_id)
    for path in (runs / run_id).iterdir():
        text = path.read_text().replace(source, run_id).replace("1795436628.", "1795436700.")
        for old, new in edits:
            text = text.replace(old, new)
        path.write_text(text)


def _carrier_retired(tmp_path: Path, replaced: bool) -> ChunkManager:
    """A v0.1.8 partial replacement, then its carrier is removed, or replaced and that removed.

    The carrier of a v0.1.8 partial replacement only records overwrites_index_ranges over an old
    span: run-complete-0 holds slots [0, 10) and the carrier took [4, 6) from it.
    """
    store = fixture_store(tmp_path, "v018-minimal")
    for gone in ("run-complete-1", "run-complete-2", "run-failed", "run-started"):
        shutil.rmtree(fc(store) / "runs" / gone)
    # The v0.1.8 recorder copies the slice meta, plugin included, into every span it writes; the
    # fixture builder gave its spans none, and a force_reingest finds prior spans by plugin.
    segment = fc(store) / "runs/run-complete-0/events-00001.jsonl"
    segment.write_text(segment.read_text().replace('"group":"grp",', '"group":"grp","plugin":"t",'))
    carrier = (('"time_index_ranges":[[0,9]]', '"time_index_ranges":[[4,5]]'), ('"batch_id":"batch-0"', '"batch_id":"batch-0","overwrites_index_ranges":[[4,5]],"time_min":"2024-01-01T00:00:00","time_max":"2024-01-02T00:00:00"'))  # fmt: skip
    _v018_run(store, "run-complete-0", "run-carrier", *carrier)
    m = open_manager(tmp_path)
    old = lambda: [s.slot_ranges for s in m.spans_of_run(product=PRODUCT, run_id="run-complete-0")]  # noqa: E731
    assert old() == [((0, 4), (6, 10))], "the carrier does not trim the old span as v0.1.8 read it"
    target = "span_run-carrier_batch-0_grp"
    if replaced:
        start(m, "later")
        cover = SpanCoverage(group="grp", arrays=["grp/v"], time_index_ranges=[[4, 5]], time_min="2024-01-01T00:00:00", time_max="2024-01-02T00:00:00")  # fmt: skip
        metrics = ResultMetrics(storage=StorageMetrics(bytes=1), pipeline=PipelineMetrics(coverage=[cover]))  # fmt: skip
        result = IngestResult(outputs=OutputPaths(primary="file:///tmp/x"), output_format="zarr", metrics=metrics)  # fmt: skip
        SpanRecorder(m).register_run(result, "later", PRODUCT, {"plugin": "t", "group": "grp"}, force_reingest=True)  # fmt: skip
        assert target not in {s.key for s in m.list_spans(product=PRODUCT)}, "the replace kept it"
        (target,) = [s.key for s in m.spans_of_run(product=PRODUCT, run_id="later")]
    m.mark_chunks_replaced([target], PRODUCT, time.time())
    return m


_CARRIER_RETIRED = pytest.mark.parametrize("replaced", [True, False], ids=["replaced", "removed"])


@_CARRIER_RETIRED
def test_a_v018_carrier_retired_keeps_the_old_span_trimmed(tmp_path: Path, replaced: bool) -> None:
    """The old span keeps the slots the carrier left it for good, whatever happens to the carrier."""
    m = _carrier_retired(tmp_path, replaced)

    spans = m.spans_of_run(product=PRODUCT, run_id="run-complete-0")

    assert [s.slot_ranges for s in spans] == [((0, 4), (6, 10))], "the old span got its range back"


@_CARRIER_RETIRED
def test_a_v018_carrier_retired_leaves_its_slots_uncovered(tmp_path: Path, replaced: bool) -> None:
    """Once the carrier, or its replacement, is removed its payload is gone: no span covers its slots."""
    m = _carrier_retired(tmp_path, replaced)

    assert m.slot_coverage(product=PRODUCT) == {"grp": ((0, 4), (6, 10))}


def test_an_old_started_run_completed_after_the_upgrade_keeps_its_spans(
    tmp_path: Path,
) -> None:
    """A run started by v0.1.8 and completed by this version stays complete over the spans it recorded."""
    store = fixture_store(tmp_path, "v018-minimal")
    shutil.copy(fc(store) / "runs/run-complete-0/events-00001.jsonl", fc(store) / "runs/run-started/events-00001.jsonl")  # fmt: skip
    path = fc(store) / "runs/run-started/events-00001.jsonl"
    first = path.read_text().splitlines()[0].replace("run-complete-0", "run-started")
    path.write_text(first.replace("[[0,9]]", "[[40,49]]") + "\n")
    m = open_manager(tmp_path)
    run(m, "new", "grp", (30, 40))  # the first write upgrades the store
    assert "run-started" in [r.run_id for r in m.unfinished_runs(product=PRODUCT).runs]

    finish(m, "run-started")

    assert [s.slot_ranges for s in m.spans_of_run(product=PRODUCT, run_id="run-started")] == [((40, 50),)]  # fmt: skip
    assert m.slot_coverage(product=PRODUCT) == {"grp": ((0, 50),)}
    assert run_json(store, "run-started")["status"] == "complete"


def test_a_carried_over_run_takes_a_span_and_completes_without_a_restart(tmp_path: Path) -> None:
    """A writer joining a run the upgrade carried over is not refused: the span lands and the run completes."""
    store = fixture_store(tmp_path, "v018-minimal")
    m = open_manager(tmp_path)
    run(m, "new", "grp", (30, 40))  # the first write upgrades the store

    span(m, "run-started", "grp", 60, 70)
    finish(m, "run-started")

    assert run_json(store, "run-started")["status"] == "complete"
    assert [s.slot_ranges for s in m.spans_of_run(product=PRODUCT, run_id="run-started")] == [((60, 70),)]  # fmt: skip


def test_a_fresh_manager_records_an_event_into_a_carried_over_run_without_refusal(
    tmp_path: Path,
) -> None:
    """A manager that never saw the run before the upgrade records an audit event into it, then completes it."""
    store = fixture_store(tmp_path, "v018-minimal")
    upgrader = open_manager(tmp_path)
    run(upgrader, "new", "grp", (30, 40))  # the first write upgrades the store
    upgrader.close()
    fresh = open_manager(tmp_path)

    fresh.record_schema_verification(
        product=PRODUCT,
        run_id="run-started",
        group="grp",
        plugin="t",
        schema_hash="h",
        verified_at="2024-01-01T00:00:00",
        expected_time_count=1,
    )
    finish(fresh, "run-started")

    assert run_json(store, "run-started")["status"] == "complete"
    segments = sorted((fc(store) / "runs/run-started").glob("events-*.jsonl"))
    logged = [json.loads(line) for p in segments for line in p.read_text().splitlines()]
    verified = [e for e in logged if e.get("event_type") == "schema_verification"]
    assert [(e["record"]["run_id"], e["record"]["group"], e["record"]["schema_hash"]) for e in verified] == [("run-started", "grp", "h")], logged  # fmt: skip


def test_legacy_marker_restart_abandons_the_legacy_attempt_and_the_sweep_leaves_it_complete(
    tmp_path: Path,
) -> None:
    """A restart of a run the upgrade carried over ends the legacy attempt first, as any restart does."""
    store = fixture_store(tmp_path, "v018-minimal")
    m = open_manager(tmp_path)
    run(m, "new", "grp", (30, 40))  # the first write upgrades the store
    legacy = fc(store) / "attempts/run-started~ffffffffffffffffffffffffffffffff.json"
    assert legacy in markers(store, "run-started")

    start(m, "run-started")
    own = [k for r, k in kinds(store) if r == "run-started"]
    finish(m, "run-started")
    with aged(4000):
        m.abandon_stale_runs(product=PRODUCT, reason="sweep", dry_run=False)

    assert own[:1] == ["abandon"], own
    after = [k for r, k in kinds(store) if r == "run-started"]
    assert after[-1] == "complete"
    assert "abandon" not in after[after.index("complete") :]
    assert legacy not in markers(store, "run-started")


def test_legacy_abandon_concurrent_restarts_of_two_runs_number_both_legacy_abandons(
    tmp_path: Path, subtests: Any
) -> None:
    """Two upgraded runs restarted at one ledger head each get their own legacy abandon, before their restart."""
    store = fixture_store(tmp_path, "v018-minimal")
    first, second = open_manager(tmp_path), open_manager(tmp_path)
    fs, control = first.repo._control_fs(STORE)
    RunEventWriter(fs=fs, control_uri=control, product=STORE, run_id="other").close()
    run(first, "new", "grp", (30, 40))  # the first write upgrades the store
    ledger = importlib.import_module("firecube.core.controlplane._ledger")
    real, fired = ledger.number_abandon, []

    def restart_other_first(book: Any, view: Any, run_id: str, attempt: str) -> Any:
        if not fired:
            fired.append(True)
            start(second, "other")
        return real(book, view, run_id, attempt)

    try:
        with patch.object(ledger, "number_abandon", restart_other_first):
            start(first, "run-started")
        finish(first, "run-started")
        finish(second, "other")
    finally:
        first.close()
        second.close()

    log = entries(store)
    for run_id in ("run-started", "other"):
        with subtests.test(msg=run_id):
            own = [e for e in log if e["run_id"] == run_id]
            legacy = [
                i
                for i, e in enumerate(own)
                if e["kind"] == "abandon" and e.get("attempt") == ledger.LEGACY_ATTEMPT
            ]
            assert len(legacy) == 1, (run_id, kinds(store))
            assert [e["kind"] for e in own[legacy[0] :]] == ["abandon", "complete"], (run_id, kinds(store))  # fmt: skip


def test_the_sweep_of_an_old_started_run_leaves_its_run_json_abandoned(
    tmp_path: Path,
) -> None:
    """The first write is the sweep itself: the stale v0.1.8 run ends abandoned in run.json and in the ledger."""
    store = fixture_store(tmp_path, "v018-minimal")
    m = open_manager(tmp_path)

    swept = m.abandon_stale_runs(product=PRODUCT, reason="sweep", dry_run=False)

    assert swept.abandoned == ["run-started"], swept
    assert run_json(store, "run-started")["status"] == "abandoned"
    assert ("run-started", "abandon") in kinds(store)
    assert markers(store, "run-started") == []


def test_an_unstamped_v018_store_lists_runs_once_on_its_first_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The v0.1.8 store holds no product.json: the label check and the upgrade share one listing of runs/."""
    store = fixture_store(tmp_path, "v018-minimal")
    assert not (fc(store) / "product.json").exists()
    log = counted(monkeypatch, tmp_path)
    m = open_manager(tmp_path)

    run(m, "new", "grp", (30, 40))

    scans = [p for name, p in log.paths if name in ("ls", "find") and re.search(r"/\.firecube/runs/?$", p)]  # fmt: skip
    assert len(scans) == 1, scans


def test_a_store_of_runs_with_a_damaged_schema_json_is_not_upgraded(
    tmp_path: Path,
) -> None:
    """Bytes that are no JSON name no layout: the writer refuses, and does not replace the document."""
    store = fixture_store(tmp_path, "v018-minimal")
    (fc(store) / "schema.json").write_text("{not json")

    with pytest.raises(ManifestError, match=r"schema\.json"):
        run(open_manager(tmp_path), "new", "grp", (30, 40))

    assert (fc(store) / "schema.json").read_text() == "{not json"
    assert not (fc(store) / "ledger").exists() and kinds(store) == []


def test_an_empty_schema_json_reads_as_the_old_layout_and_upgrades(
    tmp_path: Path,
) -> None:
    """A schema.json that holds `{}` names no layout; the store has runs, so the first writer upgrades it."""
    store = fixture_store(tmp_path, "v018-minimal")
    (fc(store) / "schema.json").write_text("{}")

    run(open_manager(tmp_path), "new", "grp", (30, 40))

    doc = json.loads((fc(store) / "schema.json").read_text())
    assert (doc["schema_version"], doc["layout"]) == ("v3", "ledger-v1")
    assert sorted(rid for rid, _ in kinds(store)) == sorted([*OLD_RUNS, "ledger-upgrade", "new"])


class _Crash(BaseException):
    """Stands for a process that dies at a chosen step of the upgrade."""


def _foreign_checkpoint(tmp_path: Path, runs: int) -> Path:
    """Build a store of ``runs`` runs over other spans with a checkpoint at its head; return its dir."""
    donor = tmp_path / "donor"
    donor.mkdir()
    m = open_manager(donor)
    for i in range(runs):
        run(m, f"foreign-{i}", "alien", (100 + 10 * i, 110 + 10 * i))
    m.write_checkpoint(PRODUCT)
    m.close()
    return fc(donor / STORE) / "checkpoint"


def _manifests(store: Path) -> list[str]:
    root = fc(store) / "checkpoint/manifests"
    return sorted(p.relative_to(root).as_posix() for p in root.glob("*/*.json"))


def _clean_upgrade(tmp_path: Path) -> ChunkManager:
    """Upgrade a copy of the v0.1.8 fixture that holds no checkpoint of another history."""
    clean = tmp_path / "clean"
    clean.mkdir()
    fixture_store(clean, "v018-minimal")
    m = open_manager(clean)
    m.open_for_writing(product=PRODUCT)
    return m


def _stop_upgrade_at(monkeypatch: pytest.MonkeyPatch, method: str, *, after: bool) -> None:
    """Kill the upgrader at ``method``: before it runs, or right after it returned."""
    from firecube.core.controlplane._upgrade import LegacyUpgrade

    real = getattr(LegacyUpgrade, method)

    def cut(self: Any, *args: Any, **kwargs: Any) -> Any:
        if after:
            real(self, *args, **kwargs)
        raise _Crash

    monkeypatch.setattr(LegacyUpgrade, method, cut)


def test_a_foreign_checkpoint_at_the_head_is_replaced_by_the_rebuilt_one(
    tmp_path: Path,
) -> None:
    """A self-consistent checkpoint of other spans at the upgrade's head number never hides the history."""
    reference = _clean_upgrade(tmp_path)
    store = fixture_store(tmp_path, "v018-minimal")
    shutil.copytree(_foreign_checkpoint(tmp_path, 5), fc(store) / "checkpoint")

    open_manager(tmp_path).open_for_writing(product=PRODUCT)

    reader = open_manager(tmp_path)
    assert reader.slot_coverage(product=PRODUCT) == reference.slot_coverage(product=PRODUCT)
    assert reader.slot_coverage(product=PRODUCT) == {"grp": ((0, 30),)}
    keys = lambda m: [s.key for s in m.list_spans(product=PRODUCT)]  # noqa: E731
    assert keys(reader) == keys(reference)
    assert _manifests(store) == [f"00000000/{5:020d}.json"], "a foreign manifest still stands"


def test_a_foreign_manifest_at_a_later_number_is_gone_when_the_ledger_reaches_it(
    tmp_path: Path,
) -> None:
    """The checkpoint a writer makes at number 9 is its own, not the foreign manifest that sat there."""
    store = fixture_store(tmp_path, "v018-minimal")
    shutil.copytree(_foreign_checkpoint(tmp_path, 9), fc(store) / "checkpoint")
    (fc(store) / "checkpoint/_hint.json").unlink()  # no hint names it: only its number does

    m = open_manager(tmp_path)
    m.open_for_writing(product=PRODUCT)
    m.abandon_run(
        product=PRODUCT, run_id="run-started", reason="r"
    )  # number 6; a checkpoint needs none open
    fill(tmp_path, 3, "more", base_slot=200)  # numbers 7 to 9
    m.write_checkpoint(PRODUCT)

    assert [e["n"] for e in entries(store)] == list(range(1, 10))
    coverage = open_manager(tmp_path).slot_coverage(product=PRODUCT)
    assert set(coverage) == {"grp", "g"}, f"foreign coverage after the checkpoint: {coverage}"
    assert coverage["grp"] == ((0, 30),)


def test_a_checkpoint_a_crashed_upgrader_left_is_kept_byte_for_byte(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rerun of an upgrade that died before the swap rebuilds the same manifest and leaves it alone."""
    store = fixture_store(tmp_path, "v018-minimal")
    schema = (fc(store) / "schema.json").read_bytes()
    _stop_upgrade_at(monkeypatch, "_swap", after=False)
    with pytest.raises(_Crash):
        open_manager(tmp_path).open_for_writing(product=PRODUCT)
    monkeypatch.undo()
    assert (fc(store) / "schema.json").read_bytes() == schema, "the crash left the layout swapped"
    (manifest,) = fc(store).glob("checkpoint/manifests/*/*.json")
    stat = lambda: (manifest.stat().st_ino, manifest.stat().st_mtime_ns, manifest.read_bytes())  # noqa: E731
    left = stat()

    open_manager(tmp_path).open_for_writing(product=PRODUCT)

    assert stat() == left, "the rerun rewrote a manifest that already held its bytes"
    assert json.loads((fc(store) / "schema.json").read_text())["layout"] == "ledger-v1"
    assert _manifests(store) == [
        manifest.relative_to(fc(store) / "checkpoint/manifests").as_posix()
    ]


@pytest.mark.parametrize(
    ("how", "error"),
    [("refused", ManifestError), ("lost", ControlPlaneCorruptionError)],
    ids=["swap_refused_every_time", "swap_reports_success_and_lands_nothing"],
)
def test_a_manifest_that_cannot_be_replaced_leaves_the_store_v2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str, error: type[Exception]
) -> None:
    """The layout is not committed while a foreign manifest at the head stands; the next writer upgrades."""
    store = fixture_store(tmp_path, "v018-minimal")
    schema = (fc(store) / "schema.json").read_bytes()
    shutil.copytree(_foreign_checkpoint(tmp_path, 5), fc(store) / "checkpoint")
    real = FsspecFilesystem.compare_replace

    def refuse(fs: Any, uri: Any, validator: Any, data: bytes) -> Any:
        if "/checkpoint/manifests/" in uri.path:
            if how == "refused":
                raise PreconditionFailed(uri.to_str(), "the replacement never lands")
            return validator
        return real(fs, uri, validator, data)

    monkeypatch.setattr(FsspecFilesystem, "compare_replace", refuse)
    with pytest.raises(error):
        open_manager(tmp_path).open_for_writing(product=PRODUCT)
    monkeypatch.undo()
    assert (fc(store) / "schema.json").read_bytes() == schema, "the layout was committed"

    open_manager(tmp_path).open_for_writing(product=PRODUCT)

    assert json.loads((fc(store) / "schema.json").read_text())["layout"] == "ledger-v1"
    assert open_manager(tmp_path).slot_coverage(product=PRODUCT) == {"grp": ((0, 30),)}


def _rename_old_run(store: Path, old: str, new: str) -> None:
    runs = fc(store) / "runs"
    (runs / old).rename(runs / new)
    for path in (runs / new).iterdir():
        path.write_text(path.read_text().replace(old, new))


@pytest.mark.parametrize("later_failed", [True, False], ids=["with_a_later_failed_run", "alone"])
def test_a_legacy_run_named_fence_is_numbered_beside_the_fence_run(
    tmp_path: Path, later_failed: bool
) -> None:
    """The token of the fence is no run's token: both entries stand once and the legacy record is untouched."""
    store = fixture_store(tmp_path, "v018-minimal")
    _rename_old_run(store, "run-complete-2", "fence")
    if not later_failed:
        shutil.rmtree(fc(store) / "runs/run-failed")
    record = (fc(store) / "runs/fence/run.json").read_bytes()

    for _ in range(2):
        m = open_manager(tmp_path)
        m.open_for_writing(product=PRODUCT)
        m.close()

    found = [(e["run_id"], e["kind"], e["op"]) for e in entries(store)]
    assert found.count(("ledger-upgrade", "maintenance", "upgrade-fence")) == 1, found
    assert found.count(("fence", "complete", "upgrade:fence")) == 1, found
    assert (fc(store) / "runs/fence/run.json").read_bytes() == record
    assert (fc(store) / "runs/ledger-upgrade").is_dir()


def test_a_legacy_run_named_ledger_upgrade_keeps_its_entry_and_the_fence_takes_another_id(
    tmp_path: Path,
) -> None:
    """The fence run never takes the id of a run the cube holds, so its record is not the fence's."""
    store = fixture_store(tmp_path, "v018-minimal")
    _rename_old_run(store, "run-complete-2", "ledger-upgrade")
    record = (fc(store) / "runs/ledger-upgrade/run.json").read_bytes()

    open_manager(tmp_path).open_for_writing(product=PRODUCT)

    found = [(e["run_id"], e["kind"], e["op"]) for e in entries(store)]
    assert found.count(("ledger-upgrade", "complete", "upgrade:ledger-upgrade")) == 1, found
    assert found.count(("ledger-upgrade-2", "maintenance", "upgrade-fence")) == 1, found
    assert (fc(store) / "runs/ledger-upgrade/run.json").read_bytes() == record
    assert (fc(store) / "runs/ledger-upgrade-2/run.json").is_file()


@pytest.mark.parametrize(
    "edit", [{"kind": "complete"}, {"run_id": "other-run"}], ids=["kind", "run"]
)
def test_an_entry_with_the_fence_token_for_another_kind_or_run_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, edit: dict[str, str]
) -> None:
    """An entry that carries the fence's token but is not the fence stops the upgrade; schema.json stays v2."""
    store = fixture_store(tmp_path, "v018-minimal")
    schema = (fc(store) / "schema.json").read_bytes()
    _stop_upgrade_at(monkeypatch, "_fence", after=True)
    with pytest.raises(_Crash):
        open_manager(tmp_path).open_for_writing(product=PRODUCT)
    monkeypatch.undo()
    (path,) = [p for p in fc(store).glob("ledger/*/*.json") if json.loads(p.read_text())["op"] == "upgrade-fence"]  # fmt: skip
    path.write_text(json.dumps({**json.loads(path.read_text()), **edit}))

    with pytest.raises(ControlPlaneCorruptionError):
        open_manager(tmp_path).open_for_writing(product=PRODUCT)

    assert (fc(store) / "schema.json").read_bytes() == schema


def test_wedged_upgrade_message_names_the_run_that_ended_and_the_recovery_heading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run of the old release that ended after the fence is named, with the recovery page heading."""
    store = fixture_store(tmp_path, "v018-minimal")
    _stop_upgrade_at(monkeypatch, "_checkpoint", after=False)
    with pytest.raises(_Crash):
        open_manager(tmp_path).open_for_writing(product=PRODUCT)
    monkeypatch.undo()
    old = fc(store) / "runs/run-started/run.json"
    old.write_text(json.dumps({**json.loads(old.read_text()), "status": "complete"}))

    with pytest.raises(ControlPlaneCorruptionError) as raised:
        open_manager(tmp_path).open_for_writing(product=PRODUCT)

    text = str(raised.value)
    assert "run-started" in text
    page = "docs/operations/recover/recover-interrupted-upgrade.md"
    assert page in text
    assert (REPO / page).is_file()
    assert "recover.md" not in text
    assert "An upgrade interrupted while an older writer ran" not in text
    assert "run the command again" not in text


# --- lifecycle, spec rules 21 to 27 ---------------------------------------------------------------------


@pytest.mark.parametrize(("case", "shift", "stale"), [("fresh_marker_old_run_json", 0, False), ("shift_121", 121, True), ("shift_119", 119, False)])  # fmt: skip
def test_the_heartbeat_of_an_attempt_is_its_marker_hb(
    tmp_path: Path, case: str, shift: int, stale: bool
) -> None:
    """A run is stale 120 s after the hb of its marker, whatever the updated_at of its run.json says."""
    store, m = tmp_path / STORE, open_manager(tmp_path)
    start(m, "a")
    (marker,) = markers(store, "a")
    assert isinstance(marker_doc(marker)["hb"], (int, float))
    if case == "fresh_marker_old_run_json":
        path = fc(store) / "runs/a/run.json"
        path.write_text(json.dumps({**json.loads(path.read_text()), "updated_at": 0.0}))

    with aged(shift):
        found = [r.run_id for r in open_manager(tmp_path).stale_runs(product=PRODUCT)]

    assert found == (["a"] if stale else [])


def test_run_json_is_written_only_by_the_attempt_it_names(
    tmp_path: Path,
) -> None:
    """The old attempt of a restarted run id cannot overwrite the run.json of the new one."""
    store, first, second = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(first, "a")
    start(second, "a")
    path = fc(store) / "runs/a/run.json"
    before = path.read_bytes()

    span(first, "a", "g", 0, 10)
    with contextlib.suppress(Exception):
        finish(first, "a")

    live = [p for p in markers(store, "a") if not marker_doc(p)["tomb"]]
    assert path.read_bytes() == before
    assert json.loads(before)["attempt"] == marker_doc(live[0])["attempt"]


def _replaced_attempt(tmp_path: Path) -> tuple[ChunkManager, ChunkManager]:
    """Run ``r`` started by one manager, started again by a second, the first one's completion refused."""
    first, second = open_manager(tmp_path), open_manager(tmp_path)
    start(first, "r")
    start(second, "r")
    with pytest.raises(RunAlreadyTerminalError):
        finish(first, "r")
    return first, second


def test_superseded_attempt_failure_numbers_nothing_and_leaves_the_new_attempt_to_complete(
    tmp_path: Path,
) -> None:
    """After its completion is refused, the replaced process records no failure for the run."""
    store = tmp_path / STORE
    first, second = _replaced_attempt(tmp_path)
    (old,) = [p for p in markers(store, "r") if marker_doc(p)["tomb"]]

    with pytest.raises(RunAlreadyTerminalError):
        SpanRecorder(first).register_run_failure(
            run_id="r",
            product=PRODUCT,
            output_path="file:///tmp/x",
            output_format="zarr",
            slice_meta={"plugin": "t"},
            error="boom",
        )

    assert kinds(store) == [("r", "abandon")]
    assert entries(store)[0]["attempt"] == marker_doc(old)["attempt"]
    finish(second, "r")
    assert kinds(store) == [("r", "abandon"), ("r", "complete")]
    assert run_json(store, "r")["status"] == "complete"


def test_superseded_attempt_span_is_refused_and_stays_out_of_the_new_attempt(
    tmp_path: Path,
) -> None:
    """A replaced process cannot append a span event to the run its replacement owns."""
    first, second = _replaced_attempt(tmp_path)

    store = tmp_path / STORE
    with pytest.raises(RunAlreadyTerminalError):
        span(first, "r", "g", 0, 10)
    finish(second, "r")

    assert second.spans_of_run(product=PRODUCT, run_id="r") == ()
    written = "".join(p.read_text() for p in sorted((fc(store) / "runs/r").glob("events-*.jsonl")))
    assert '"group"' not in written, "the replaced process wrote a span event into the new attempt"


def test_an_abandon_that_a_completion_beat_reports_it(tmp_path: Path, tap: Tap) -> None:
    """The abandoner reads back, sees the completion came first, changes nothing more and says so."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(m, "a")
    span(m, "a", "g", 0, 10)
    main, paused, gate, said = threading.get_ident(), threading.Event(), threading.Event(), []

    def abandon() -> None:
        try:
            said.append(str(other.abandon_run(product=PRODUCT, run_id="a", reason="r")))
        except Exception as exc:
            said.append(str(exc))

    worker = threading.Thread(target=abandon)

    def on_call(name: str, kind: str, key: str) -> None:
        if name != "create_if_absent" or not key.startswith("ledger/"):
            return
        if threading.get_ident() == main and not worker.is_alive() and not said:
            worker.start()  # tombstones the marker, then waits at its own create
            assert paused.wait(10), "the abandon never reached its create"
        elif threading.get_ident() != main and not paused.is_set():
            paused.set()
            assert gate.wait(30)

    tap(on_call)
    finish(m, "a")
    gate.set()
    assert worker.ident is not None, "the completion never created a ledger entry"
    worker.join(30)

    assert kinds(store) == [("a", "complete"), ("a", "abandon")]
    assert re.search(r"completed before", said[0], re.I), said
    assert m.read_run(product=PRODUCT, run_id="a").status == "complete"
    assert len(m.spans_of_run(product=PRODUCT, run_id="a")) == 1


def test_removing_a_tombstone_first_makes_sure_of_an_abandon_entry(
    tmp_path: Path,
) -> None:
    """An abandoner that died after its tombstone leaves a marker; the sweep numbers the abandon first."""
    code = "T.start(m, 'a'); m.abandon_run(product=T.PRODUCT, run_id='a', reason='r')"
    died = spawn(tmp_path, code, kill={"after": r"^compare_replace attempts/"})
    assert died.returncode == KILLED, died.err
    store = tmp_path / STORE
    (marker,) = markers(store, "a")
    doc = marker_doc(marker)  # read before the sweep: the sweep removes the marker
    assert doc["tomb"] and entries(store) == []

    with aged(4000):
        open_manager(tmp_path).abandon_stale_runs(product=PRODUCT, reason="r", dry_run=False)

    abandon = ("abandon", f"abandon:{doc['attempt']}")
    assert [(e["kind"], e["op"]) for e in entries(store)] == [abandon]
    assert markers(store, "a") == []


def test_an_error_after_the_entry_records_no_failure(
    tmp_path: Path, tap: Tap, caplog: pytest.LogCaptureFixture
) -> None:
    """A run.json write that raises after the entry exits 0 with a warning; the next writer finishes it."""
    store, m = tmp_path / STORE, open_manager(tmp_path)
    armed = []

    def break_run_json(name: str, kind: str, key: str) -> None:
        if name == "create_if_absent" and key.startswith("ledger/"):
            armed.append(key)
        elif armed and kind == "write" and key == "runs/a/run.json" and len(armed) == 1:
            raise OSError("disk full")

    tap(break_run_json)
    start(m, "a")
    span(m, "a", "g", 0, 10)
    caplog.set_level(logging.WARNING)

    finish(m, "a")

    assert kinds(store) == [("a", "complete")]
    warned = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert any(re.search(r"run\.json|run record", text) for text in warned), warned
    assert m.read_run(product=PRODUCT, run_id="a").status == "complete"
    assert len(m.spans_of_run(product=PRODUCT, run_id="a")) == 1
    armed.append("disarm")
    run(open_manager(tmp_path), "b")
    assert run_json(store, "a")["status"] == "complete"


@pytest.mark.parametrize("case", ["ledger_head", "parquet_template"])
def test_a_run_refused_before_its_first_write_takes_no_number(tmp_path: Path, case: str) -> None:
    """The exclusive claim refuses a run: the ledger head stays, the run is failed, a fresh target stays fresh."""
    if case == "ledger_head":
        m, other, store = open_manager(tmp_path), open_manager(tmp_path), tmp_path / STORE
        run(m, "a")
        assert len(entries(store)) == 1
        with hold_exclusive_maintenance(other, PRODUCT, "maint"):
            with pytest.raises(ProductUnderMaintenanceError):
                start(m, "refused")
            assert len(entries(store)) == 1
        assert "refused" not in {r.run_id for r in m.list_runs(product=PRODUCT)}
        assert run_json(store, "refused")["status"] == "failed"
        return

    class Parquet(GenericParquetIngestor):
        PRODUCT_NAME = name = "parquet_safety"

        def discover_source_files(self, ctx: Any) -> list[str]:
            return ["first"]

        def build_dataset(self, group: Any, batch: Any, ctx: Any) -> Any:
            return pa.table({"item": batch.items, "value": [1]})

    options = {"pipeline_workers": 1, "pipeline_batch_size": 1, "no_progress": True}
    context = lambda: make_test_context(  # noqa: E731
        tmp_path,
        product="parquet_safety",
        format="parquet",
        options=options,
        execution=ExecutionParams(write_mode="direct"),
    )
    binding = make_test_binding(tmp_path, product="parquet_safety", format="parquet")
    holder = ChunkManager(binding=binding, workspace=tmp_path)
    refused = pytest.raises(Exception, match="maintenance")
    with hold_exclusive_maintenance(holder, "parquet_safety", "maint"), refused:
        Parquet().run(context())

    Parquet().run(context())

    assert list((tmp_path / "parquet_safety").glob("*.parquet"))


def test_a_run_refused_after_a_checkpoint_is_left_out_of_the_listing_but_its_record_says_failed(
    tmp_path: Path,
) -> None:
    """A refused run takes no number, so no listing shows it; `run.json` and a read of the run still say failed."""
    m, other, store = open_manager(tmp_path), open_manager(tmp_path), tmp_path / STORE
    run(m, "a", "g", (0, 10))
    m.write_checkpoint(PRODUCT)
    with (
        hold_exclusive_maintenance(other, PRODUCT, "maint"),
        pytest.raises(ProductUnderMaintenanceError),
    ):
        start(m, "refused")

    listed = {r.run_id: r.status for r in open_manager(tmp_path).list_runs(product=PRODUCT)}

    assert run_json(store, "refused")["status"] == "failed"
    assert m.read_run(product=PRODUCT, run_id="refused").status == "failed"
    assert listed.get("refused") is None and listed["a"] == "complete", listed
    assert open_manager(tmp_path).list_runs(product=PRODUCT, status="damaged") == []
    shutil.rmtree(fc(store) / "checkpoint")
    full = {r.run_id: r.status for r in open_manager(tmp_path).list_runs(product=PRODUCT)}
    assert full.get("refused") is None and full["a"] == "complete", full
    assert run_json(store, "refused")["status"] == "failed"


def _refused_retry_store(parent: Path) -> Path:
    """Run ``r`` completes with ledger number 1; a second attempt under ``r`` is refused."""
    m, holder, store = open_manager(parent), open_manager(parent), parent / STORE
    run(m, "r", "g", (0, 10))
    with (
        hold_exclusive_maintenance(holder, PRODUCT, "maint"),
        pytest.raises(ProductUnderMaintenanceError),
    ):
        start(m, "r")
    assert run_json(store, "r")["status"] == "failed"
    return store


def _cli_statuses(store: Path, *flags: str) -> dict[str, str]:
    argv = ["chunks", "runs", "list", "--target", store.as_uri(), "--format", "json", *flags]
    result = CliRunner().invoke(cli, argv)
    assert result.exit_code == 0, result.output
    return {row["run_id"]: row["status"] for row in json.loads(result.output)}


def test_a_refused_retry_keeps_the_ledger_outcome_in_a_listing_without_a_checkpoint(
    tmp_path: Path,
) -> None:
    """The ledger holds run r as complete, so the full read lists it complete, not failed from the refused retry."""
    store = _refused_retry_store(tmp_path)
    assert not (fc(store) / "checkpoint").exists()

    assert _cli_statuses(store) == {"r": "complete"}
    listed = {r.run_id: r for r in open_manager(tmp_path).list_runs(product=PRODUCT)}
    assert (listed["r"].status, listed["r"].ledger_number) == ("complete", 1), listed


def test_a_refused_retry_keeps_the_ledger_outcome_when_the_first_checkpoint_follows_it(
    tmp_path: Path,
) -> None:
    """A checkpoint first published after the refusal folds the entry of r: r is complete, with a summary or not."""
    store = _refused_retry_store(tmp_path)

    rebuilt = CliRunner().invoke(cli, ["chunks", "compact", "rebuild", "--target", store.as_uri()])
    assert rebuilt.exit_code == 0, rebuilt.output
    assert (fc(store) / "checkpoint").exists()

    listed = {r.run_id: r for r in open_manager(tmp_path).list_runs(product=PRODUCT)}
    assert (listed["r"].status, listed["r"].ledger_number) == ("complete", 1), listed
    assert _cli_statuses(store) == {"r": "complete"}


@pytest.mark.parametrize("checkpoint", ["before_refusal", "after_refusal", "none"])
def test_the_status_filter_agrees_with_the_ledger_outcome_of_a_refused_retry(
    tmp_path: Path, checkpoint: str
) -> None:
    """`--status complete` lists run r and `--status failed` does not, whenever the checkpoint was written."""
    m, holder, store = open_manager(tmp_path), open_manager(tmp_path), tmp_path / STORE
    run(m, "r", "g", (0, 10))
    if checkpoint == "before_refusal":
        m.write_checkpoint(PRODUCT)
    with (
        hold_exclusive_maintenance(holder, PRODUCT, "maint"),
        pytest.raises(ProductUnderMaintenanceError),
    ):
        start(m, "r")
    if checkpoint == "after_refusal":
        m.write_checkpoint(PRODUCT)
    assert (fc(store) / "checkpoint").exists() == (checkpoint != "none")

    reader = open_manager(tmp_path)
    by_status = {
        s: [r.run_id for r in reader.list_runs(product=PRODUCT, status=s)]
        for s in ("complete", "failed")
    }

    assert by_status == {"complete": ["r"], "failed": []}
    assert list(_cli_statuses(store, "--status", "complete")) == ["r"]
    assert _cli_statuses(store, "--status", "failed") == {}


def test_a_refused_retry_reads_back_with_the_ledger_outcome_and_no_damage(tmp_path: Path) -> None:
    """A read of run r gives complete with the number of its entry, and reports no damage."""
    _refused_retry_store(tmp_path)

    info = open_manager(tmp_path).read_run(product=PRODUCT, run_id="r")

    assert (info.status, info.ledger_number, info.is_damaged, info.error) == (
        "complete",
        1,
        False,
        None,
    )


def test_markers_are_flat_names_and_the_listing_does_not_grow(
    tmp_path: Path,
) -> None:
    """A live run is one flat key under attempts/, and 1000 finished runs leave that listing empty."""
    m = open_manager(tmp_path)
    start(m, "live")
    live = [p.name for p in (fc(tmp_path / STORE) / "attempts").glob("*") if p.name[0] != "."]
    assert len(live) == 1 and re.fullmatch(r"live~[^/]+\.json", live[0]), live
    finish(m, "live")
    for index in range(1000):
        run(m, f"done-{index}")

    binding = make_test_binding(tmp_path, product=STORE, label=PRODUCT)
    fs = cast(Any, create_filesystem(binding))
    assert fs.ls(binding.identity.product_uri.join(".firecube", "attempts")) == []


@pytest.mark.concurrency
@pytest.mark.parametrize(
    "where",
    [
        "local",
        pytest.param(
            "ceph",
            marks=[
                pytest.mark.s3,
                pytest.mark.skipif(
                    not os.environ.get("FIRECUBE_OBJSTORE_URL"),
                    reason="FIRECUBE_OBJSTORE_URL not set; an external Ceph endpoint is never required",
                ),
            ],
            id="s3-ceph",
        ),
    ],
)
def test_twelve_processes_take_each_number_once(tmp_path: Path, where: str) -> None:
    """Twelve processes of twenty commits each give the numbers 1 to 240 once, and the fold of them."""
    s3 = None
    if where == "ceph":
        s3 = {
            "url": os.environ["FIRECUBE_OBJSTORE_URL"],
            "prefix": f"ledger-{uuid.uuid4().hex[:12]}",
        }
    store, go = tmp_path / STORE, time.time() + 3
    try:
        jobs = [launch(tmp_path, f"T.commits(m, {w}, 20)", start_at=go, s3=s3) for w in range(12)]
        assert [reap(job).returncode for job in jobs] == [0] * 12
        reader = open_manager(tmp_path, s3)
        if s3 is None:
            assert [e["n"] for e in entries(store)] == list(range(1, 241))
        slots = tuple((3 * k, 3 * k + 2) for k in range(240))
        assert reader.slot_coverage(product=PRODUCT) == {"g": slots}
        statuses = {r.status for r in reader.list_runs(product=PRODUCT)}
        assert len(reader.list_runs(product=PRODUCT)) == 240 and statuses == {"complete"}
    finally:
        if s3 is not None:
            binding = binding_of(tmp_path, s3)
            with contextlib.suppress(Exception):
                cast(Any, create_filesystem(binding)).rm(
                    binding.identity.product_uri, recursive=True
                )


# --- footprint, read-back, sweep fence, heartbeat, lock --------------


@pytest.mark.parametrize("later", [False, True], ids=["span_before_join", "spans_both_sides"])
def test_a_run_written_by_two_managers_keeps_the_footprint_of_its_spans(
    tmp_path: Path, later: bool
) -> None:
    """The footprint of a run that changed hands is that of one writer; a lost one misses a conflict."""
    joined, solo = tmp_path / "joined", tmp_path / "solo"
    first, one = open_manager(joined), open_manager(solo)
    for m in (first, one):
        start(m, "a")
        span(m, "a", "g", 0, 10)
    first.close()
    second = open_manager(joined)
    for m in (second, one):
        if later:
            span(m, "a", "g", 20, 30)
        finish(m, "a")

    want = {"g": [[0, 9], [20, 29]] if later else [[0, 9]]}
    assert [e["footprint"] for e in entries(joined / STORE)] == [want]
    assert [e["footprint"] for e in entries(solo / STORE)] == [want]
    low = 20 if later else 0  # a second span of batch "b" replaces the first one's record
    assert second.spans_overlapping(product=PRODUCT, group="g", start=low, end=low + 10)


def test_an_unreadable_segment_before_the_join_makes_the_footprint_unknown(
    tmp_path: Path, tap: Tap
) -> None:
    """A footprint that cannot be rebuilt is null, so the span still overlaps; it is never empty."""
    first = open_manager(tmp_path)
    start(first, "a")
    span(first, "a", "g", 0, 10)
    first.close()
    second = open_manager(tmp_path)

    def unreadable(key: str) -> None:
        raise OSError(f"injected: {key}")

    fired, _ = once_before(tap, r"^(read_bytes|open|read_snapshot) runs/a/events-", unreadable)
    finish(second, "a")

    assert fired, "no segment of the run was read"
    assert [e["footprint"] for e in entries(tmp_path / STORE)] == [None]
    assert len(second.spans_overlapping(product=PRODUCT, group="g", start=0, end=10)) == 1


@pytest.mark.parametrize(
    ("keeps_failing", "then"),
    [(False, "nothing"), (True, "failure"), (True, "failure_elsewhere"), (True, "abandon")],
)
def test_a_completion_whose_read_back_fails_stays_a_completion(
    tmp_path: Path, tap: Tap, keeps_failing: bool, then: str
) -> None:
    """After its entry exists no failure, abandon or later writer turns a completion into anything else."""
    store, m = tmp_path / STORE, open_manager(tmp_path)
    start(m, "a")
    span(m, "a", "g", 0, 10)
    state = {"created": False, "failing": True}

    def read_back_fails(name: str, kind: str, key: str) -> None:
        if name == "create_if_absent" and key.startswith("ledger/"):
            state["created"] = True
        elif kind == "read" and key.startswith("ledger/") and state["created"] and state["failing"]:
            state["failing"] = keeps_failing
            raise OSError("injected: the read-back failed")

    tap(read_back_fails)

    if keeps_failing:
        with pytest.raises(CommitOutcomeUnknownError):
            finish(m, "a")
        state["failing"] = False
        other = open_manager(tmp_path) if then == "failure_elsewhere" else m
        if then == "abandon":
            with pytest.raises(RunAlreadyTerminalError, match="completed before the abandon"):
                m.abandon_run(product=PRODUCT, run_id="a", reason="r")
        else:
            with pytest.raises(RunCompletedFirstError):
                SpanRecorder(other).register_run_failure(
                    run_id="a",
                    product=PRODUCT,
                    output_path="file:///tmp/x",
                    output_format="zarr",
                    slice_meta={"plugin": "t"},
                    error="boom",
                )
    else:
        finish(m, "a")

    assert kinds(store) == [("a", "complete")] + [("a", "abandon")] * (then == "abandon")
    assert m.read_run(product=PRODUCT, run_id="a").status == "complete"
    if then != "abandon":  # an abandon changes nothing; the next writer or the sweep finishes it
        record = run_json(store, "a")
        assert (record["status"], record["ledger_number"]) == ("complete", 1)
        assert markers(store, "a") == []


@pytest.mark.parametrize(
    "case",
    ["renewal_alone", "claim_and_renewal", "claim_before_tombstone", "claim_after_tombstone",
     "claim_after_final_listing", "marker_changes_after_tombstone", "marker_changes_before_delete"],
)  # fmt: skip
def test_the_sweep_keeps_a_marker_while_its_run_may_still_hold_a_claim(
    tmp_path: Path, tap: Tap, case: str
) -> None:
    """A renewal or a claim that lands during the sweep never leaves a held claim without its marker."""
    store, m, sweeper = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(m, "a")
    region = WriteDomain(PRODUCT, "zarr_region", "g")
    # where the sweep is when the owner acts, whether it claims, whether it renews its marker
    point, claims, renews = {
        "renewal_alone": (r"^read_bytes runs/a/run\.json", False, True),
        "claim_and_renewal": (r"^read_bytes runs/a/run\.json", True, True),
        "claim_before_tombstone": (r"^compare_replace attempts/a~", True, False),
        "claim_after_tombstone": (r"^create_if_absent ledger/", True, False),
        "claim_after_final_listing": (r"^compare_delete attempts/a~", True, False),
        "marker_changes_after_tombstone": (r"^create_if_absent ledger/", False, True),
        "marker_changes_before_delete": (r"^compare_delete attempts/a~", False, True),
    }[case]
    refused: list[str] = []

    def owner_acts(key: str) -> None:
        if renews:
            path = markers(store, "a")[0]
            path.write_text(json.dumps({**marker_doc(path), "hb": time.time()}))
        if claims:
            try:
                m.acquire_claim(product=PRODUCT, domain=region, owner_id="a")
            except RunAlreadyTerminalError as exc:
                refused.append(str(exc))

    with aged(4000):
        fired, _ = once_before(tap, point, owner_acts)
        swept = sweeper.abandon_stale_runs(product=PRODUCT, reason="r", dry_run=False)

    after_tombstone = case in ("claim_after_tombstone", "claim_after_final_listing")
    held = [c.domain for c in sweeper.held_claims(product=PRODUCT)]
    assert fired, f"the sweep never reached {point}"
    assert (swept.skipped_fresh, swept.skipped_claims) == (
        ["a"] if renews else [],
        [region.identifier] if case == "claim_before_tombstone" else [],
    )
    assert bool(refused) == after_tombstone
    assert held == ([region.identifier] if claims and not after_tombstone else [])
    assert [marker_doc(p)["tomb"] for p in markers(store, "a")] == (
        [] if after_tombstone else [case.startswith(("claim_before", "marker_changes"))]
    )
    assert kinds(store) == ([] if case in ("renewal_alone", "claim_and_renewal") else [("a", "abandon")])  # fmt: skip


@pytest.mark.parametrize("case", ["tombstoned_refuses", "live_claim_survives_sweep"])
def test_the_claim_fence_never_waits_for_a_stalled_heartbeat_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """A claim is answered while the marker's heartbeat write hangs; a granted one keeps the marker."""
    ledger = importlib.import_module("firecube.core.controlplane._ledger")
    beat = cast(dict[str, Any], ledger.LedgerRunWriter.__init__.__kwdefaults__)
    monkeypatch.setitem(beat, "attempt_heartbeat_s", 0.02)
    stalled, release, answer = threading.Event(), threading.Event(), []
    real = FsspecFilesystem.compare_replace

    def swap(fs: Any, uri: Any, validator: Any, data: bytes) -> Any:
        if threading.current_thread().name.startswith("firecube-attempt") and "/attempts/" in uri.path:  # fmt: skip
            stalled.set()
            release.wait(20)
        return real(fs, uri, validator, data)

    monkeypatch.setattr(FsspecFilesystem, "compare_replace", swap)
    store, owner, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    region = WriteDomain(PRODUCT, "zarr_region", "late")

    def claim() -> None:
        try:
            owner.acquire_claim(product=PRODUCT, domain=region, owner_id="a")
            answer.append("granted")
        except RunAlreadyTerminalError:
            answer.append("refused")

    try:
        start(owner, "a")
        assert stalled.wait(5), "the heartbeat never wrote"
        if case == "tombstoned_refuses":
            other.abandon_run(product=PRODUCT, run_id="a", reason="r")
        else:
            path = markers(store, "a")[0]
            path.write_text(json.dumps({**marker_doc(path), "hb": time.time() - 200}))
        asker = threading.Thread(target=claim, daemon=True)
        asker.start()
        asker.join(5)

        refuses = case == "tombstoned_refuses"
        assert answer == ["refused" if refuses else "granted"], "the fence waited for the stall"
        assert not release.is_set()
        held = [c.domain for c in other.held_claims(product=PRODUCT)]
        assert held == ([] if refuses else [region.identifier])
        if not refuses:
            swept = other.abandon_stale_runs(product=PRODUCT, reason="r", dry_run=False)
            assert swept.skipped_claims == [region.identifier] and len(markers(store, "a")) == 1
    finally:
        release.set()
        owner.close()
        other.close()


@pytest.mark.parametrize("ended", ["tombstoned", "swept"])
@pytest.mark.parametrize("group", ["/", "g"], ids=["root", "unstored_group"])
@pytest.mark.parametrize(
    ("category", "name"), [("zarr_append", "{group}"), ("zarr_schema_global", "{group}:setup")]
)
def test_an_ended_attempt_takes_no_append_or_schema_claim(
    tmp_path: Path, category: str, name: str, group: str, ended: str
) -> None:
    """A marker-covered claim of an attempt whose marker is tombstoned or gone is refused and not kept."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    start(m, "a")
    if ended == "tombstoned":
        other.abandon_run(product=PRODUCT, run_id="a", reason="r")
        assert [marker_doc(p)["tomb"] for p in markers(store, "a")] == [True]
    else:
        with aged(4000):
            assert other.abandon_stale_runs(product=PRODUCT, reason="r", dry_run=False).abandoned == ["a"]  # fmt: skip
        assert markers(store, "a") == []
    domain = WriteDomain(PRODUCT, category, name.format(group=group))

    with pytest.raises(RunAlreadyTerminalError):
        m.acquire_claim(product=PRODUCT, domain=domain, owner_id=f"a:{group}")

    assert other.held_claims(product=PRODUCT) == ()
    assert not [p for p in (store / ".firecube" / "claims").glob("*") if domain.claim_name in p.name]  # fmt: skip


@pytest.mark.parametrize("group", ["new_group", "a/b", "/F024"])
def test_an_ingest_swept_before_its_first_append_claim_writes_no_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, group: str
) -> None:
    """The sweep removes a paused ingest's marker before its append claim on an unstored group."""
    import numpy as np
    import xarray as xr

    ledger = importlib.import_module("firecube.core.controlplane._ledger")
    monkeypatch.setitem(
        cast(dict[str, Any], ledger.LedgerRunWriter.__init__.__kwdefaults__),
        "attempt_heartbeat_s",
        1e9,
    )

    class Ingest(GenericZarrIngestor):
        PRODUCT_NAME = name = "gz_reads"
        time_dim_name = "time"

        def discover_source_files(self, ctx: Any) -> list[int]:
            return [0, 1]

        def get_batch_groups(self, items: Any, ctx: Any) -> list[str]:
            return [group]

        def build_dataset(self, group: str, items: list[int], ctx: Any) -> Any:
            return xr.Dataset(
                {"value": (("time", "x"), np.ones((2, 2)))},
                coords={
                    "time": np.datetime64("2024-01-01", "ns")
                    + np.asarray(items).astype("timedelta64[s]"),
                    "x": [0, 1],
                },
            )

    label, swept = "gz_reads.zarr", []
    sweeper = ChunkManager(binding=make_test_binding(tmp_path, product=label, label=label), workspace=tmp_path)  # fmt: skip
    real = ManifestRepository.acquire_claim

    def acquire(self: Any, *, product: str, domain: WriteDomain, **kw: Any) -> Any:
        if domain.category == "zarr_append" and not swept:
            with aged(4000):
                swept.extend(sweeper.abandon_stale_runs(product=label, reason="paused", dry_run=False).abandoned)  # fmt: skip
        return real(self, product=product, domain=domain, **kw)

    monkeypatch.setattr(ManifestRepository, "acquire_claim", acquire)
    options = {"pipeline_workers": 1, "pipeline_batch_size": 2, "no_progress": True}
    ctx = make_test_context(
        tmp_path,
        product=label,
        options={**options, "zarr_chunk_shape": {"time": 2, "x": 2}},
        execution=ExecutionParams(write_mode="direct"),
    )
    try:
        with contextlib.suppress(Exception):
            Ingest().run(ctx)
    finally:
        sweeper.close()

    assert len(swept) == 1, "the sweep never ran before the append claim"
    assert not list((tmp_path / label).rglob("value/zarr.json")), "the swept ingest wrote a payload"


def test_a_failed_start_leaves_no_heartbeat_renewing_its_marker(
    tmp_path: Path, tap: Tap, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After a start that raised and a closed manager, nothing keeps the marker fresh."""
    ledger = importlib.import_module("firecube.core.controlplane._ledger")
    beat = cast(dict[str, Any], ledger.LedgerRunWriter.__init__.__kwdefaults__)
    monkeypatch.setitem(beat, "attempt_heartbeat_s", 0.02)

    def refuse(key: str) -> None:
        raise OSError(f"injected: {key}")

    m, threads_before = open_manager(tmp_path), set(threading.enumerate())
    once_before(tap, r"^create_if_absent runs/a/run\.json", refuse)
    with pytest.raises(Exception, match="injected"):
        start(m, "a")
    m.close()

    (marker,) = markers(tmp_path / STORE, "a")
    before = marker_doc(marker)["hb"]
    time.sleep(0.3)
    assert marker_doc(marker)["hb"] == before
    new = [t for t in threading.enumerate() if t not in threads_before]
    assert [t.name for t in new if t.name.startswith("firecube-attempt")] == []


def test_two_finishes_of_one_run_in_one_manager_number_one_completion(
    tmp_path: Path, tap: Tap
) -> None:
    """The second finisher waits for the first and ends in the same state; neither fails."""
    store, m = tmp_path / STORE, open_manager(tmp_path)
    start(m, "a")
    span(m, "a", "g", 0, 10)
    barrier, outcome = threading.Barrier(2), []

    def hold_the_first_create(name: str, kind: str, key: str) -> None:
        if name == "create_if_absent" and key.startswith("ledger/") and not outcome:
            outcome.append("held")
            time.sleep(0.5)  # long enough for the other finisher to reach its own commit

    def finisher() -> None:
        barrier.wait(10)
        try:
            finish(m, "a")
            outcome.append("ok")
        except Exception as exc:
            outcome.append(repr(exc))

    tap(hold_the_first_create)
    threads = [threading.Thread(target=finisher) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)

    assert sorted(outcome) == ["held", "ok", "ok"], outcome
    assert kinds(store) == [("a", "complete")]
    assert run_json(store, "a")["status"] == "complete" and markers(store, "a") == []


# --- the lifecycle under interleavings of its storage calls ---------------------------

ACTORS = ("complete", "abandon", "restart", "sweep", "recover", "admit", "heartbeat")
SKEW = {"sweep": 4000.0, "recover": 200.0}  # seconds a sweeper's clock runs ahead of the owners'
OWNED = {"a": (0, "g"), "b": (20, "h")}  # run id -> (first slot of its span, its region claim)
ENDS = {"complete": "complete", "abandon": "abandoned", "failed": "failed"}  # entry kind -> status
FIRST = {"a": 0, "b": 20, "c": 40}  # first slot of the span of each run
REGION_A = WriteDomain(PRODUCT, "zarr_region", "g").identifier
SOLO: dict[tuple[str, bool], int] = {}  # (actor, starts nine entries in) -> storage steps it takes


def folded(store: Path) -> dict[tuple[str, Any], str]:
    """The fold of the stored entries: the first terminal entry of each (run, attempt) wins."""
    done: dict[tuple[str, Any], str] = {}
    for e in entries(store):
        if e["kind"] in ENDS:
            done.setdefault((e["run_id"], e.get("attempt")), e["kind"])
    return done


def keyed(names: Sequence[str]) -> list[str]:
    """Name the actors; a second of one kind is ``name#1`` and works on run b, not on run a."""
    return [f"{n}#{names[:i].count(n)}" if n in names[:i] else n for i, n in enumerate(names)]


def play(
    root: Path,
    keys: Sequence[str],
    schedule: Sequence[str],
    sch: Scheduler,
    stranded: Path,
    owed: bool = False,
) -> tuple[list[str], list[tuple[str, str]]]:
    """Start runs a and b, run the actors ``keys`` over ``schedule``, and return what broke.

    With ``recover`` among the actors the store starts from ``stranded``: run c died after its
    entry, so its marker holds ``op`` and ``seen`` while run.json and the marker are unfinished.
    With ``owed`` the store starts with nine finished runs, so that the first entry of the history
    takes number 10 and its writer races the others with the checkpoint it owes.
    """
    problems: list[str] = []
    store, real, trace = root / STORE, time.time, []
    seeded = "recover" in keys
    if seeded or owed:
        shutil.copytree((stranded if seeded else stranded / "prior") / STORE, store)

    def ahead() -> float:
        return real() + SKEW.get(sch.actors.get(threading.get_ident(), "").partition("#")[0], 0)

    own = {run_id: open_manager(root) for run_id in OWNED}
    ms = {key: open_manager(root) for key in (*keys, "watch")}
    claims, attempt = {}, {}
    try:
        sch.begin()  # before the heartbeats are made: they wait for this history's schedule
        with patch.object(time, "time", ahead):
            for run_id, (first, name) in OWNED.items():
                with sch.adopting("heartbeat" if run_id == "a" else "heartbeat#1"):
                    start(own[run_id], run_id)
                domain = WriteDomain(PRODUCT, "zarr_region", name)
                claims[run_id] = own[run_id].acquire_claim(
                    product=PRODUCT, domain=domain, owner_id=run_id
                )
                span(own[run_id], run_id, "g", first, first + 10)
                attempt[run_id] = next(
                    (marker_doc(p)["attempt"] for p in markers(store, run_id)), None
                )

            def act(key: str) -> Callable[[], Any]:
                who, run_id, m = key.partition("#")[0], "b" if "#" in key else "a", ms[key]

                def complete() -> None:
                    try:
                        finish(own[run_id], run_id)
                    finally:
                        with contextlib.suppress(Exception):
                            claims[run_id].release()

                def sweep() -> Any:
                    return m.abandon_stale_runs(product=PRODUCT, reason="r", dry_run=False)

                def admit() -> None:
                    MaintenanceRun(m, product=PRODUCT, op=MAINTENANCE_OP_SCRUB, run_id="m").admit()

                def touch() -> None:
                    """A second writer of the attempt renews its marker: the owner's swap is refused."""
                    fs, control = m.repo._control_fs(PRODUCT)
                    marker = importlib.import_module(
                        "firecube.core.controlplane._ledger"
                    ).AttemptMarker
                    marker(fs, control, run_id, attempt[run_id]).beat()

                abandon = partial(m.abandon_run, product=PRODUCT, run_id=run_id, reason="r")
                restart = partial(start, m, run_id)
                return {"complete": complete, "abandon": abandon, "restart": restart, "touch": touch,
                        "sweep": sweep, "recover": sweep, "admit": admit}[who]  # fmt: skip

            def named() -> dict[str, Any]:
                return {r: run_json(store, r).get("attempt") for r in OWNED}

            def over() -> dict[str, bool]:
                """Which attempts have ended: a tombstone, no marker, or a terminal entry."""
                docs = {r: [marker_doc(p) for p in markers(store, r)] for r in OWNED}
                return {
                    r: (r, attempt[r]) in folded(store)
                    or not any(d["attempt"] == attempt[r] and not d["tomb"] for d in docs[r])
                    for r in OWNED
                }

            seen = ({p.name for p in markers(store)}, named())
            before, alive_at_first_wait = over(), {}

            def watch(actor: str, label: str) -> None:
                nonlocal seen, before
                who, now = actor.partition("#")[0], named()
                if who == "heartbeat" and label == "tick":  # the first wait it was let go from
                    alive_at_first_wait.setdefault(actor, not before["b" if "#" in actor else "a"])
                before = over()
                mine = "b" if "#" in actor else "a"
                held = {c.domain for c in ms["watch"].held_claims(product=PRODUCT)}
                names = {p.name for p in markers(store)}
                if any(now[r] != seen[1][r] and (who != "restart" or r != mine) for r in OWNED):
                    problems.append(f"{actor} at {label} changed the attempt that run.json names")
                if (
                    who not in ("complete", "heartbeat")
                    and REGION_A in held
                    and any(n.startswith("a~") for n in seen[0] - names)
                ):
                    problems.append(
                        f"{actor} at {label} removed the marker of a while its claim is held"
                    )
                if (
                    who == "admit"
                    and sch.outcome.get(actor, ("",))[0] == "ok"
                    and (
                        {n for n in names if not n.startswith("maint~")}
                        or (REGION_A in held and ("a", attempt["a"]) not in folded(store))
                    )
                ):
                    problems.append(
                        f"the admission at {label} admitted while a live attempt held a marker or a claim"
                    )
                seen = (names, now)

            actors = {key: act(key) for key in keys if not key.startswith("heartbeat")}
            trace = sch.run(schedule, actors, watch)
            for run_id in (r for r, ended in over().items() if not ended):
                try:  # an attempt nobody tombstoned still completes: no heartbeat ended it
                    finish(own[run_id], run_id)
                except RunAlreadyTerminalError as exc:
                    problems.append(f"run {run_id}: its live attempt was refused: {exc}")
            fold, reader = folded(store), ms["watch"]
            beats = {a for a, s in trace if s != "tick"}
            problems += [
                f"{key} made no storage step, so no renewal was driven"
                for key in keys
                if key.startswith("heartbeat")
                and key not in beats
                and alive_at_first_wait.get(key, True)  # an attempt that ended stops its heartbeat
            ]
            for run_id in (*OWNED, *"c" * seeded):
                doc = run_json(store, run_id)
                want = ENDS.get(fold.get((run_id, doc.get("attempt")), ""), "started")
                got = reader.read_run(product=PRODUCT, run_id=run_id).status
                if not doc["status"] == got == want:
                    problems.append(
                        f"run {run_id}: run.json says {doc['status']}, read_run {got}, the fold of its attempt {want}"
                    )
            won = sorted({r for (r, _), k in fold.items() if k == "complete" and r in FIRST})
            cover = {
                g: tuple(map(tuple, v)) for g, v in reader.slot_coverage(product=PRODUCT).items()
            }
            if cover != ({"g": tuple((FIRST[r], FIRST[r] + 10) for r in won)} if won else {}):
                problems.append(f"slot_coverage {cover} is not that of the completed runs {won}")
            # The fold of the stored entries from entry 1 is `won`; a checkpoint must not change it.
            found = {
                "spans_overlapping": reader.spans_overlapping(
                    product=PRODUCT, group="g", start=0, end=100
                ),
                "list_spans": reader.list_spans(product=PRODUCT, chunk_type="span"),
            }
            for question, spans in found.items():
                if {(s.meta or {}).get("run_id") for s in spans} != set(won):
                    problems.append(f"{question} does not answer the completed runs {won}")
            if reader.has_active_spans(product=PRODUCT) != bool(won):
                problems.append(f"has_active_spans disagrees with the completed runs {won}")
            if seeded and (
                markers(store, "c")
                or "c" not in {r for (r, _), k in fold.items() if k == "complete"}
            ):
                problems.append("recover left the stranded completion of run c unfinished")
            for key, (kind, value) in sch.outcome.items():
                who, run_id, ok = key.partition("#")[0], "b" if "#" in key else "a", kind == "ok"
                first = fold.get((run_id, attempt[run_id]))
                ended = {k for (r, _), k in fold.items() if r == run_id}
                if who == "complete" and (
                    ok != (first == "complete") or (not ok and first != "abandon")
                ):
                    problems.append(
                        f"{key} exited {int(not ok)} but the fold gives its attempt {first}"
                    )
                ok = ok and not (isinstance(value, dict) and value.get("abandoned") is False)
                if who == "abandon" and ((ok and "abandon" not in ended) or (not ok and not ended)):
                    problems.append(
                        f"{key} said {'abandoned' if ok else 'void'} but the attempts ended as {ended}"
                    )
                if who in ("sweep", "recover") and kind != "ok":
                    problems.append(f"{key} raised {value!r}")
            with patch.object(time, "time", lambda: real() + 4000):  # the documented commands
                reader.abandon_stale_runs(product=PRODUCT, reason="cleanup", dry_run=False)
                for p in markers(store):
                    with contextlib.suppress(Exception):
                        reader.abandon_run(
                            product=PRODUCT, run_id=p.name.split("~")[0], reason="cleanup"
                        )
            if left := markers(store):
                problems.append(
                    f"markers that no documented command removes: {[p.name for p in left]}"
                )
    finally:
        sch.release()  # a setup that failed must not leave a heartbeat held
        for run_id in claims:
            with contextlib.suppress(Exception):
                claims[run_id].release()
        for m in (*own.values(), *ms.values()):
            m.close()
    return problems, trace


@pytest.fixture(scope="module")
def stranded(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, int]:
    """A store in which run c died after its ledger entry, and the exit code of its process.

    Both stores hold nine runs before the first entry of a history, so that the entry which takes
    number 10 is the one whose writer owes a checkpoint: ``root/STORE`` with run c as number 10
    (its writer died before the checkpoint), ``root/prior/STORE`` with nothing after the nine.
    """
    root = tmp_path_factory.mktemp("stranded")
    fill(root / "prior", 9, "p")
    shutil.copytree(root / "prior" / STORE, root / STORE)
    died = spawn(root, "T.run(m, 'c', 'g', (40, 50))", kill={"after": r"^create_if_absent ledger/"})
    return root, died.returncode


@pytest.mark.concurrency
@pytest.mark.parametrize("scope", ["ci", pytest.param("all", marks=pytest.mark.slow)])
@pytest.mark.parametrize(
    "group",
    [*itertools.combinations_with_replacement(ACTORS, 2), ("heartbeat", "touch"), ()],
    ids=lambda g: "+".join(g) or "triples",
)
def test_no_interleaving_of_the_lifecycle_breaks_an_invariant(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stranded: tuple[Path, int],
    scope: str,
    group: tuple[str, ...],
) -> None:
    """Each pair of actors (exhaustive up to 12 steps, else 100 draws) and three seeded ones keep every invariant of the lifecycle.

    Some histories start nine entries in, so a checkpoint writer races the others: the answers
    after the history are those of the fold of every entry (`won`).
    """
    sch, rng = Scheduler(), random.Random(23)
    SteppingFilesystem.install(monkeypatch, sch, FsspecFilesystem, FsspecAtomicWriter)
    monkeypatch.setitem(
        cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__), "heartbeat_threshold_s", 1e9
    )
    monkeypatch.setitem(
        cast(dict[str, Any], FilesystemClaimService.__init__.__kwdefaults__),
        "heartbeat_interval_s",
        10**9,
    )

    def sizes(keys: list[str], owed: bool = False) -> dict[str, int]:
        for key in keys:
            if (key, owed) not in SOLO:
                name = f"solo-{len(SOLO)}"
                solo = play(tmp_path / name, [key], [key] * 60, sch, stranded[0], owed)
                SOLO[key, owed] = len(solo[1])
        return {key: SOLO[key, owed] for key in keys}

    def triple() -> list[str]:
        names = rng.choices(ACTORS, k=3)
        while names.count("heartbeat") > 2:  # only two attempts have a heartbeat thread
            names = rng.choices(ACTORS, k=3)
        return keyed(names)

    plans: list[tuple[list[str], Sequence[str], bool]] = []
    if group:
        every = histories(sizes(keyed(group)), rng)
        plans = [
            (keyed(group), s, False)
            for s in (rng.sample(every, min(48, len(every))) if scope == "ci" else every)
        ]
    for _ in range(0 if group else 150 if scope == "ci" else 300):
        keys = triple()
        plans.append((keys, histories(sizes(keys), rng, exhaustive_max=-1, sampled=1)[0], False))
    # Histories that start nine entries in: the first entry takes number 10, and its writer
    # writes the checkpoint while the other actors run. They are few because a checkpoint costs
    # as much as the rest of a history.
    for _ in range((6 if group else 12) * (1 if scope == "ci" else 4)):
        keys = keyed(group) if group else triple()
        every = histories(sizes(keys, True), rng, exhaustive_max=-1, sampled=1)
        plans.append((keys, every[0], True))
    try:
        importlib.import_module("firecube.core.controlplane._ledger")
        gap = []
    except ModuleNotFoundError as exc:
        gap = [f"the ledger module is absent: {exc}"]
    if stranded[1] != KILLED:
        gap.append(f"the stranded completion of run c was not made: exit code {stranded[1]}")
    for n, (keys, schedule, owed) in enumerate(plans):
        problems, trace = play(tmp_path / f"h{n}", keys, schedule, sch, stranded[0], owed)
        shutil.rmtree(tmp_path / f"h{n}")
        if problems or gap:
            pytest.fail(
                f"history {n} of {len(plans)}, actors {keys}, schedule {','.join(schedule)}, trace {trace}: "
                + "; ".join([*gap, *problems])
            )


# --- the checkpoint against the rules of the ledger (spec rules 5, 14, 15 and 20) ----------------


def asked(parent: Path, *, runs: bool = True) -> dict[str, Any]:
    """What a fresh manager answers about the spans, the coverage and the runs of ``parent``."""
    with contextlib.closing(open_manager(parent)) as q:
        windows = ((0, 10), (600, 610))
        near = {w: q.spans_overlapping(product=PRODUCT, group="g", start=w[0], end=w[1]) for w in windows}  # fmt: skip
        coverage = q.slot_coverage(product=PRODUCT)
        found: dict[str, Any] = {
            "coverage": {g: tuple(map(tuple, v)) for g, v in coverage.items()},
            "near": {w: sorted(s.key for s in spans) for w, spans in near.items()},
        }
        if runs:
            listed = q.list_spans(product=PRODUCT, chunk_type="span", include_replaced=True)
            records = q.list_spans(product=PRODUCT, chunk_type="run")
            found["spans"] = sorted((s.key, s.status, s.slot_ranges) for s in listed)
            found["runs"] = sorted((r.run_id, r.status) for r in q.list_runs(product=PRODUCT))
            found["run_records"] = sorted((r.key, r.status) for r in records)
        return found


@pytest.fixture(scope="module", params=["complete", "failed"])
def twice_ended(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> tuple[str, Callable[[Path], Path]]:
    """A store whose run ``same`` is ended twice by two writers of ONE attempt: entries 10 and 11.

    The first writer completes the run as entry 10 and then owes checkpoint 10. The second passed
    its reconciliation before the first wrote its token, so it numbers its own end, a completion or
    a failure, as entry 11 after the first one. Returns the kind of the second end and a function
    that copies the store into a directory.
    """
    root, kind = tmp_path_factory.mktemp(f"twice-{request.param}"), request.param
    with pytest.MonkeyPatch.context() as mp:
        for cls, setting, never in (
            (RunEventWriter, "heartbeat_threshold_s", 1e9),
            (FilesystemClaimService, "heartbeat_interval_s", 10**9),
        ):
            mp.setitem(cast(dict[str, Any], cls.__init__.__kwdefaults__), setting, never)
        first, second = open_manager(root), open_manager(root)
        for index in range(9):
            run(first, f"f{index}")
        start(first, "same")

        def early_span(m: ChunkManager, batch: str, low: int) -> None:
            cover = SpanCoverage(group="g", arrays=["g/v"], time_index_ranges=[[low, low + 9]])
            m.record_span(product=PRODUCT, run_id="same", batch_id=batch, group="g", status="active", coverage=cover, meta={"plugin": "t", "group": "g"})  # fmt: skip

        early_span(first, "early", 0)
        begin, sch = threading.Event(), Scheduler()
        # Where a writer has reconciled and not yet planned its number.
        held = "read_bytes checkpoint/_hint.json"
        create = "create_if_absent ledger/00000000/%020d.json"

        def end_second() -> None:
            assert begin.wait(10)
            early_span(second, "late", 600)
            if kind == "complete":
                finish(second, "same")
            else:
                second.record_run_failed(product=PRODUCT, run_id="same", output_path="file:///tmp/x", output_format="zarr", size=1, meta={"plugin": "t"}, error="boom")  # fmt: skip

        def until(actor: str, ready: Callable[[], bool]) -> Iterator[str]:
            for _ in range(300):
                if ready() or actor in sch.outcome:
                    return
                yield actor

        def schedule() -> Iterator[str]:
            yield from until("first", lambda: sch.blocked.get("first") == held)
            begin.set()
            yield from until("second", lambda: sch.blocked.get("second") == held)
            yield from until("first", lambda: ("first", create % 10) in sch.trace)
            yield from until("second", lambda: sch.blocked.get("second") == create % 11)
            yield from until("first", lambda: False)
            yield from until("second", lambda: False)

        class Dynamic:
            """The scheduler lists its schedule once before it starts the actors, then draws it."""

            drawn = 0

            def __iter__(self) -> Iterator[str]:
                self.drawn += 1
                return iter(("first", "second")) if self.drawn == 1 else schedule()

        SteppingFilesystem.install(mp, sch, FsspecFilesystem, FsspecAtomicWriter)
        sch.run(cast(Any, Dynamic()), {"first": lambda: finish(first, "same"), "second": end_second})  # fmt: skip
    first.close()
    second.close()
    ended = entries(root / STORE)[9:]
    assert [e["n"] for e in ended] == [10, 11], sch.outcome
    assert len({e["attempt"] for e in ended}) == 1, "the premise: both entries end one attempt"
    assert [e["kind"] for e in ended] == ["complete", "complete" if kind == "complete" else "failed"]  # fmt: skip
    assert json.loads((fc(root / STORE) / "checkpoint" / "_hint.json").read_text())["N"] == 10

    def copy_into(into: Path) -> Path:
        shutil.copytree(root / STORE, into / STORE)
        return into / STORE

    return kind, copy_into


@pytest.mark.parametrize("where", ["second_in_the_tail", "both_folded"])
def test_two_terminal_entries_of_one_attempt_answer_as_the_fold_of_entry_1(
    tmp_path: Path, twice_ended: tuple[str, Callable[[Path], Path]], where: str
) -> None:
    """The first terminal entry of an attempt wins, whether the second is in the tail or in the checkpoint."""
    _, copy_into = twice_ended
    store = copy_into(tmp_path)
    if where == "both_folded":
        shutil.rmtree(fc(store) / "checkpoint")
        with contextlib.closing(open_manager(tmp_path)) as writer:
            writer.write_checkpoint(PRODUCT)
    hint = json.loads((fc(store) / "checkpoint" / "_hint.json").read_text())
    assert hint["N"] == (10 if where == "second_in_the_tail" else 11)
    shutil.copytree(store, tmp_path / "replay" / STORE)
    shutil.rmtree(fc(tmp_path / "replay" / STORE) / "checkpoint")

    through_checkpoint = asked(tmp_path)

    assert through_checkpoint == asked(tmp_path / "replay"), "the checkpoint is not the fold of entry 1"  # fmt: skip
    assert through_checkpoint["coverage"] == {"g": ((0, 10),)}, "the second end of the attempt took effect"  # fmt: skip


def test_the_manifest_of_a_checkpoint_is_the_same_from_any_base(
    tmp_path: Path, twice_ended: tuple[str, Callable[[Path], Path]]
) -> None:
    """Checkpoint 11 folded from checkpoint 10 and from nothing is the same file, duplicate end included."""
    _, copy_into = twice_ended
    from_ten, from_zero = copy_into(tmp_path / "from-ten"), copy_into(tmp_path / "from-zero")
    shutil.rmtree(fc(from_zero) / "checkpoint")
    for parent in (from_ten.parent, from_zero.parent):
        with contextlib.closing(open_manager(parent)) as writer:
            writer.write_checkpoint(PRODUCT)
    key = "checkpoint/manifests/00000000/00000000000000000011.json"

    assert (fc(from_ten) / key).read_bytes() == (fc(from_zero) / key).read_bytes()


@pytest.mark.parametrize("hint_at", [9000, 999, 1999])
def test_a_hint_off_the_head_numbers_the_next_entry_at_head_plus_one(
    tmp_path: Path, history: Callable[[int, Path], Path], hint_at: int
) -> None:
    """A hint beyond the head, or at the end of a shard behind it, loses no entry and pins no hint."""
    store = history(2010, tmp_path)
    manifest = f"checkpoint/manifests/{hint_at // 10000:08d}/{hint_at:020d}.json"
    hint = fc(store) / "checkpoint" / "_hint.json"
    hint.write_text(json.dumps({"N": hint_at, "manifest": manifest, "sha256": "0" * 64}))
    m = open_manager(tmp_path)
    run(m, "new", "g", (0, 10))

    numbers = [e["n"] for e in entries(store)]
    assert numbers == list(range(1, 2012)), "the new entry skipped a number"
    through_hint = asked(tmp_path, runs=False)
    m.write_checkpoint(PRODUCT)
    m.close()
    assert json.loads(hint.read_text())["N"] == 2011, "the hint still holds a number past the head"
    shutil.rmtree(fc(store) / "checkpoint")
    replayed = asked(tmp_path, runs=False)
    assert through_hint == replayed, "a checkpoint reader differs from the replay"
    assert through_hint["coverage"] == {"g": ((0, 10),)}


class _ClientError(Exception):
    """Stands for the error of a storage client library."""


class _Stop(BaseException):
    """An interrupt: the post-commit audit step must not swallow it."""


@pytest.mark.parametrize("error", [OSError, _ClientError, _Stop])
def test_audit_failure_after_commit_warns_and_never_fails_the_run(
    tmp_path: Path, error: type
) -> None:
    """An Exception from the audit append after the terminal entry commits warns and never fails the run."""
    store = tmp_path / STORE
    m = open_manager(tmp_path)
    real = FsspecFilesystem.create_if_absent
    warnings: list[str] = []

    def audit_write_fails(self: FsspecFilesystem, uri: Any, data: Any) -> Any:
        if uri.path.endswith(".jsonl") and entries(store):
            raise error("audit segment write failed")
        return real(self, uri, data)

    fields = RunRecordFields(target_uri=store.as_uri(), output_format="zarr", meta={})
    run = MaintenanceRun(m, product=PRODUCT, op="archive_restore", run_id="restore", run_record=fields, warn=warnings.append)  # fmt: skip
    run.admit(upgrade=True)
    with patch.object(FsspecFilesystem, "create_if_absent", audit_write_fails), run.claimed():
        run.start()
        if error is _Stop:
            with pytest.raises(_Stop):
                run.complete()
        else:
            run.complete()
            assert run_json(store, "restore")["status"] == "complete"
            assert len(warnings) == 1
            assert "is complete, but its maintenance record is not written" in warnings[0]
    assert kinds(store) == [("restore", "complete")]
    assert m.held_claims(product=PRODUCT) == ()
    m.close()


def test_superseded_attempt_maintenance_failure_numbers_nothing(tmp_path: Path) -> None:
    """A maintenance run another manager started again records no failure when its completion is refused."""
    store, m, other = tmp_path / STORE, open_manager(tmp_path), open_manager(tmp_path)
    fields = RunRecordFields(target_uri=store.as_uri(), output_format="zarr", meta={})
    run = MaintenanceRun(m, product=PRODUCT, op="archive_restore", run_id="restore", run_record=fields)  # fmt: skip
    run.admit(upgrade=True)

    with pytest.raises(RunAlreadyTerminalError), run.claimed():
        run.start()
        start(other, "restore")  # the same run id resumed by a second manager
        run.complete()

    assert kinds(store) == [("restore", "abandon")]
    finish(other, "restore")
    assert kinds(store) == [("restore", "abandon"), ("restore", "complete")]
    m.close()
    other.close()


@pytest.mark.contract
@pytest.mark.parametrize(
    "entry",
    [
        "start",
        "start_with_replacement",
        "maintenance_start",
        "repository_start",
        "resuming_writer",
        "first_span_event",
        "first_schema_verification_event",
    ],
)
def test_a_run_id_with_a_run_json_segment_is_refused_and_writes_nothing(
    tmp_path: Path, entry: str
) -> None:
    """A run id whose segment is ``run.json`` is refused before any file under ``.firecube/`` is written or changed."""
    m = open_manager(tmp_path)
    start(m, "other")
    control = tmp_path / STORE / ".firecube"

    def snapshot() -> dict[Path, bytes | None]:
        return {
            p.relative_to(control): p.read_bytes() if p.is_file() else None
            for p in control.rglob("*")
        }

    before = snapshot()
    bad = "parent/run.json/child"

    with pytest.raises(ValueError, match="run_id"):
        if entry == "start":
            start(m, bad)
        elif entry == "start_with_replacement":
            m.record_run_started_with_replacement(product=PRODUCT, run_id=bad, replaces=[])
        elif entry == "maintenance_start":
            m.record_maintenance_started(product=PRODUCT, run_id=bad, op=MAINTENANCE_OP_SCRUB)
        elif entry == "repository_start":
            m.repo.record_run_started(
                product=PRODUCT,
                run_id=bad,
                output_path="file:///tmp/x",
                output_format="zarr",
                size=1,
                meta={"plugin": "t"},
            )
        elif entry == "resuming_writer":
            m.repo._writer(PRODUCT, bad, resume_existing=True)
        elif entry == "first_span_event":
            m.repo.record_span_event(
                product=PRODUCT, run_id=bad, batch_id="b", group="g", status="active"
            )
        else:
            m.repo.record_schema_verification_event(
                product=PRODUCT,
                run_id=bad,
                group="g",
                plugin="t",
                schema_hash="x",
                verified_at="now",
                expected_time_count=0,
            )

    assert not (control / "runs" / "parent").exists()
    assert snapshot() == before
    m.close()


@pytest.mark.contract
def test_a_listing_survives_a_run_json_segment_id_held_by_the_checkpoint(tmp_path: Path) -> None:
    """A run id with a ``run.json`` segment that an older writer recorded and a checkpoint folded never aborts the listing."""
    bad = "parent/run.json/child"
    m = open_manager(tmp_path)
    run(m, "ok", "g", (0, 10))
    control = tmp_path / STORE / ".firecube"
    child = control / "runs" / bad
    child.mkdir(parents=True)
    (child / "run.json").write_text(
        json.dumps(
            {
                "run_id": bad,
                "product": PRODUCT,
                "attempt": "old",
                "status": "abandoned",
                "started_at": 1,
                "updated_at": 2,
                "completed_at": 2,
                "events": 0,
                "parts": 0,
            }
        )
    )
    (control / "runs" / "parent" / "events-00000.jsonl").write_text("{}\n")
    entry = {
        "attempt": "old",
        "base": 0,
        "footprint": {},
        "kind": "abandon",
        "n": 2,
        "op": "abandon:old",
        "replans": 0,
        "run_id": bad,
        "seen": None,
    }
    (control / "ledger" / "00000000" / "00000000000000000002.json").write_text(json.dumps(entry))
    m.write_checkpoint(PRODUCT)
    base = m.repo._view_base(PRODUCT, m.repo.ledger_view(PRODUCT))
    assert base is not None, "the checkpoint was not published"
    buckets = read_run_buckets(m.repo._checkpoint_store(PRODUCT), base)
    assert bad in buckets.winners or bad in buckets.summaries
    m.close()

    argv = ["chunks", "runs", "list", "--target", (tmp_path / STORE).as_uri(), "--format", "json"]
    result = CliRunner().invoke(cli, argv)

    assert result.exit_code == 0, result.output
    rows = {row["run_id"]: row for row in json.loads(result.output)}
    assert rows["ok"]["status"] == "complete"
    if bad in rows:
        assert rows[bad]["status"] == "damaged"
    with pytest.raises(ValueError, match="run_id"):
        open_manager(tmp_path).read_run(product=PRODUCT, run_id=bad)
