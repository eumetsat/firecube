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

"""Attempt markers have their own crash windows, fallbacks, lifecycle and upgrade path.

No other module covers `.firecube/attempts/<run id>~<attempt>.json`, the one marker of one
attempt of a run (layout `ledger-v1`). There is no store mark: `.firecube/schema.json` names the
layout. Every assertion reads files under `.firecube`, exit codes or request counts. The right
answer to "is any run unfinished or damaged?" is the answer of the run's own record, so a test
breaks the markers and checks the next writer's verdict against it.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
import traceback
import zipfile
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import boto3
import numpy as np
import pytest
import zarr
from click.testing import CliRunner
from direct_zarr_capable_test_plugin import DirectZarrCapableTestIngestor

from firecube.cli.main import cli
from firecube.core.archive._common import clear_target
from firecube.core.controlplane import SpanCoverage
from firecube.core.controlplane.events import RunEventWriter
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import RunAlreadyTerminalError
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from firecube.plugin_sdk import PluginContext, register_ingestor
from tests.helpers.kill import run_command
from tests.helpers.ledger import FIXTURES, attempt_markers, ledger_entries, schema_doc
from tests.helpers.older_release import release_tree, run_cli
from tests.helpers.runs import damage_run, write_intact_run
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import CountingMotoServer, admission_requests

pytestmark = pytest.mark.integration

PLUGIN = "direct_zarr_capable_test_plugin"
PARTIAL_PLUGIN = "partial_unit_test_plugin"
KILLED = 99
STORAGE = ["--storage-type", "local", "--storage-driver", "fsspec", "--write-mode", "direct"]
ATTEMPTS = Path(".firecube/attempts")
WRITES = ("create_if_absent", "write_atomic", "replace_atomic", "compare_replace", "publish_atomic")

_KILL_CHILD = """\
import functools, json, os, re, sys
from pathlib import Path
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
spec = json.loads(sys.argv[1])
ledger_dir, ledger_min = Path(spec["ledger"][0]), spec["ledger"][1]
def hook(cls, name):
    real = getattr(cls, name)
    @functools.wraps(real)
    def hooked(self, uri, *args, **kwargs):
        mode = args[0] if args else kwargs.get("mode", "rb")
        if re.search(spec["path"], uri.path) and (name != "open" or set(mode) & set("wa")):
            if len(list(ledger_dir.rglob("*.json"))) >= ledger_min:
                os._exit(99)
        return real(self, uri, *args, **kwargs)
    setattr(cls, name, hooked)
for name in spec["methods"]:
    for cls in (FsspecFilesystem, FsspecAtomicWriter):
        if hasattr(cls, name):
            hook(cls, name)
import importlib
importlib.import_module(spec["module"])
from firecube.cli.main import cli
cli(spec["args"], prog_name="firecube")
"""


@register_ingestor(PARTIAL_PLUGIN)
class _PartialUnitIngestor(DirectZarrCapableTestIngestor):
    """Slots 50 to 249 of an array whose stored units hold 100 slots each: three of them filled in part: 50-99, 100-149 and 200-249."""

    def discover_source_files(self, ctx: PluginContext) -> list[int]:
        return [*range(50, 150), *range(200, 250)]


def _ingest_args(
    store: Path,
    slots: tuple[int, int] | None = (0, 100),
    write_mode: str = "direct",
    plugin: str = PLUGIN,
) -> list[str]:
    argv = ["ingest", plugin, "--input-data", "file:///tmp", "--option", "no_progress=true"]
    target = ["--target", store.as_uri(), "--product-name", "p", *STORAGE[:-1], write_mode]
    window = ["--slot-start", str(slots[0]), "--slot-end", str(slots[1])] if slots else []
    return [*argv, *target, *window]


def _ingest(store: Path, slots: tuple[int, int] | None = (0, 100), **kwargs: Any) -> Any:
    return CliRunner().invoke(cli, _ingest_args(store, slots, **kwargs))


def _kill_ingest(
    store: Path,
    methods: tuple[str, ...],
    path: str,
    *,
    ledger_entries_min: int = 0,
    **kwargs: Any,
) -> int:
    """Run an ingest in a child that exits with code 99 at the first matching store call.

    The call counts only once the store holds ``ledger_entries_min`` ledger entries. ``kwargs``
    are those of ``_ingest_args``.
    """
    spec = {
        "args": _ingest_args(store, **kwargs),
        "methods": methods,
        "path": path,
        "ledger": [str(store / ".firecube/ledger"), ledger_entries_min],
        "module": __name__,
    }
    return subprocess.run(
        [sys.executable, "-c", _KILL_CHILD, json.dumps(spec)], capture_output=True, text=True
    ).returncode


def _preallocated(tmp_path: Path) -> Path:
    store = tmp_path / "cube.zarr"
    target = ["--target", store.as_uri(), "--product-name", "p", *STORAGE]
    assert CliRunner().invoke(cli, ["zarr", "preallocate", PLUGIN, *target]).exit_code == 0
    return store


def _markers(store: Path) -> list[str]:
    """The run ids of the attempt markers of ``store``, sorted."""
    return sorted(marker["run_id"] for marker in attempt_markers(store))


def _manager(tmp_path: Path, workspace: str, product: str = "cube.zarr", label: str = "p") -> Any:
    binding = make_test_binding(tmp_path, product=product, label=label)
    return ChunkManager(binding=binding, workspace=tmp_path / workspace)


def _rec(store: Path, run_id: str, product: str = "p") -> dict[str, Any]:
    record = {"product": product, "run_id": run_id, "output_path": store.as_uri(), "size": 0}
    return record | {"output_format": "zarr", "meta": {"plugin": "t"}}


def _cover(manager: ChunkManager, run_id: str, batch: str, slot: int) -> None:
    """Record one span of ``run_id`` that covers the single slot ``slot`` of group ``g``."""
    time_at = "2024-01-01T00:00:00"
    meta = {"plugin": "t", "group": "g", "time_min": time_at, "time_max": time_at}
    cover = SpanCoverage("g", ["g/a"], [[slot, slot]], True, time_min=time_at, time_max=time_at)
    manager.record_span("p", run_id, batch, "g", "active", coverage=cover, meta=meta)


@pytest.mark.parametrize(
    ("window", "methods", "path", "next_slots", "refused"),
    [
        ("marker_before_start_event", ("open", *WRITES), r"slot=0-100/events-", (0, 100), True),
        ("terminal_event_before_marker_removal", ("rm", "compare_delete"), r"/\.firecube/attempts/", (100, 200), False),
    ],
)  # fmt: skip
def test_next_writer_after_a_kill_judges_the_run_by_its_own_record(
    tmp_path: Path,
    window: str,
    methods: tuple[str, ...],
    path: str,
    next_slots: tuple[int, int],
    refused: bool,
) -> None:
    """A kill inside the marker protocol never makes the next writer miss an unfinished run.

    By the first segment write, `run.json` records the started run and its slot range, so a next
    writer on a disjoint range is admitted and one on the same range is refused.
    """
    store = _preallocated(tmp_path)

    assert _kill_ingest(store, methods, path) == KILLED

    killed_run = next((store / ".firecube/runs").glob("*slot=0-100")).name
    assert _markers(store) == [killed_run], window
    next_writer = _ingest(store, next_slots)
    assert (next_writer.exit_code != 0) is refused, next_writer.output
    assert killed_run in next_writer.output or not refused


def _age_markers(store: Path) -> None:
    """Make every attempt marker of ``store`` older than the stale threshold."""
    for marker in (store / ATTEMPTS).glob("*.json"):
        marker.write_text(json.dumps({**json.loads(marker.read_text()), "hb": time.time() - 10000}))


def _run_named(output: str, fragment: str) -> Any:
    """Run the command that ``output`` names on the line holding ``fragment``."""
    line = next(line for line in output.splitlines() if fragment in line)
    words = shlex.split(line)
    assert words[0] == "firecube", line
    return CliRunner().invoke(cli, words[1:])


def test_a_committed_run_whose_marker_remains_names_its_recovery(tmp_path: Path) -> None:
    """A run killed after its ledger entry is complete, and the refusal names the sweep that ends it."""
    store = _preallocated(tmp_path)
    numbered = len(ledger_entries(store))
    killed = _kill_ingest(
        store, ("compare_replace",), r"/runs/[^/]+/run\.json$", ledger_entries_min=numbered + 1
    )
    assert killed == KILLED
    entry = int(sorted((store / ".firecube/ledger").rglob("*.json"))[-1].stem)
    assert entry == numbered + 1 and _markers(store)

    refused = _ingest(store)

    assert refused.exit_code != 0
    message = re.search(r"Error:.*", refused.output, re.S)
    assert message, refused.output
    text = message.group(0)
    assert re.search(r"\bcomplete\b", text, re.I), text
    assert re.search(rf"ledger[^\n]*(?<!\d)0*{entry}(?!\d)", text, re.I), text
    still = r"still (?:exists?|remains?|present)|remains?"  # not "does not remain", "been removed"
    assert re.search(rf"marker\b(?:(?!\b(?:not|never|no longer)\b|been removed)[^.\n]){{0,60}}(?:{still})|marker\b[^.\n]{{0,40}}\bnot (?:yet )?(?:been )?removed", text, re.I), text  # fmt: skip
    assert not re.search(r"\b(?:dead|died|crashed|no longer running|not running)\b", text, re.I)
    assert "Non-terminal" not in text
    assert "chunks runs abandon" in text and "--all-stale" in text

    _age_markers(store)
    swept = _run_named(text, "--all-stale")
    assert swept.exit_code == 0 and _markers(store) == [], swept.output
    data = lambda: {  # noqa: E731
        p: p.stat().st_mtime_ns for p in store.rglob("*") if p.is_file() and ".firecube" not in p.parts
    }  # fmt: skip
    before = data()
    resumed = CliRunner().invoke(cli, [*_ingest_args(store), "--option", "resume_existing=true"])
    assert resumed.exit_code == 0, resumed.output
    assert '"timestamps_skipped": 100' in resumed.output
    assert data() == before


def test_a_staged_run_killed_inside_its_promotion_has_a_named_way_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, subtests: pytest.Subtests
) -> None:
    """The refusal names the prefix of the objects a killed promotion left without an array document.

    Killed at the third of three partly filled units, the target keeps two data objects. Deleting
    everything under the named prefix lets the run resume to the data of a run never killed.
    """
    run: dict[str, Any] = {"write_mode": "staged", "slots": None, "plugin": PARTIAL_PLUGIN}
    store, reference = tmp_path / "cube.zarr", tmp_path / "reference.zarr"
    killed = _kill_ingest(store, WRITES, re.escape(store.as_posix()) + r"/data/data/c/2/0$", **run)
    assert killed == KILLED
    objects = (p for p in (store / "data/data").rglob("*") if p.is_file() and p.name == "0")
    published = sorted(p.relative_to(store).as_posix() for p in objects)
    assert published == ["data/data/c/0/0", "data/data/c/1/0"]

    abandoned = _run_named(_ingest(store, **run).output, "chunks runs abandon")
    assert abandoned.exit_code == 0, abandoned.output
    waiting = _ingest(store, **run)
    assert "--all-stale" in waiting.output, f"the refusal after the abandon names no sweep: {waiting.output}"  # fmt: skip
    _age_markers(store)
    swept = _run_named(waiting.output, "--all-stale")
    assert swept.exit_code == 0 and _markers(store) == [], swept.output
    refused = _ingest(store, **run)

    assert refused.exit_code != 0
    assert all(key in refused.output for key in published), refused.output
    tokens = re.findall(r"data/data(?:/[^\s,;:'\"()\[\]]*)?", refused.output)
    prefixes = [t for t in tokens if t != "data/data" and t not in published]
    prefixes = [t for t in prefixes if published[0].startswith(t) and published[1].startswith(t)]
    assert prefixes, f"no prefix of the published objects is named: {refused.output}"
    prefix = prefixes[0]

    homes = ("core.zarr.guard.chunk_geometry", "core.zarr.guard.unit_ownership")
    homes += ("ingestor.runtime.zarr.staged_metadata", "ingestor.runtime.zarr.write_session")
    modules = [importlib.import_module(f"firecube.{name}") for name in homes]
    capped_in = [module for module in modules if hasattr(module, "LISTED_KEYS")]
    assert capped_in, "no module of the promotion refusal defines LISTED_KEYS"
    for module in capped_in:
        monkeypatch.setattr(module, "LISTED_KEYS", 1)
    again = [*_ingest_args(store, **run), "--option", "resume_existing=true"]
    capped = CliRunner().invoke(cli, again).output
    assert sum(key in capped for key in published) == 1, capped
    assert re.search(r"\b2\s+(?:\w+\s+)?(?:objects?|keys?)\b|\b(?:objects?|keys?)\b[^.\n]{0,30}\b2\b", capped), capped  # fmt: skip

    shutil.rmtree(store / prefix)
    resumed = CliRunner().invoke(cli, [*_ingest_args(store, **run), "--option", "resume_existing=true"])  # fmt: skip
    assert resumed.exit_code == 0, resumed.output
    assert _ingest(reference, **run).exit_code == 0
    for array in ("data/data", "data/lat"):
        with subtests.test(msg=array):
            got = zarr.open_array(store=store.as_posix(), path=array, mode="r")[:]
            want = zarr.open_array(store=reference.as_posix(), path=array, mode="r")[:]
            assert np.array_equal(got, want, equal_nan=True)


def test_a_kill_between_a_payload_write_and_its_ledger_entry_is_refused_not_missed(
    tmp_path: Path,
) -> None:
    """A run killed after its payload and before its ledger entry blocks writers and covers no slot."""
    store = _preallocated(tmp_path)

    assert _kill_ingest(store, ("create_if_absent",), r"/\.firecube/ledger/") == KILLED

    assert (store / "data/data/c/0/0").is_file(), "the kill came before the payload write"
    refused = _ingest(store)
    assert refused.exit_code != 0, refused.output
    assert next((store / ".firecube/runs").glob("*slot=0-100")).name in refused.output
    reader = _manager(tmp_path, "reader")
    assert list(reader.list_spans(product="p", chunk_type="span")) == []
    assert reader.slot_coverage(product="p") == {}
    reader.close()


@pytest.mark.parametrize(
    ("broken", "unfinished"),
    [("listing_fails", True), ("listing_fails", False), ("marker_unreadable", True)],
)
def test_store_with_broken_markers_gives_the_answer_of_the_run_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, broken: str, unfinished: bool
) -> None:
    """A failing or unreadable marker never reads as "no unfinished run"."""
    store = _preallocated(tmp_path)
    if unfinished:
        write_intact_run(store, label="p", run_id="stuck", status="started")
    assert _markers(store) == (["stuck"] if unfinished else [])
    fired: list[str] = []
    # The listing fails every time; the marked run's run.json fails once, so only the
    # fallback's own read of it succeeds.
    methods, pattern = {
        "listing_fails": (("ls", "find"), r"/\.firecube/attempts/?$"),
        "marker_unreadable": (("open", "read_bytes", "read_snapshot"), r"/runs/stuck/run\.json$"),
    }[broken]
    for name in methods:
        real = getattr(FsspecFilesystem, name)

        def failing(self: Any, uri: Any, *a: Any, _real: Any = real, **k: Any) -> Any:
            mode = a[0] if a and isinstance(a[0], str) else "r"
            once = broken == "marker_unreadable" and fired
            if re.search(pattern, uri.path) and not set(mode) & set("wa") and not once:
                fired.append(uri.path)
                raise OSError("injected")
            return _real(self, uri, *a, **k)

        monkeypatch.setattr(FsspecFilesystem, name, failing)

    result = _ingest(store, (100, 200))

    assert fired, "the injected failure never fired"
    assert (result.exit_code != 0) is unfinished, result.output
    assert ("stuck" in result.output) is unfinished


def test_ingest_whose_completion_read_back_fails_exits_zero_and_stays_complete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A completion whose entry exists but whose read-back failed, however often it was tried, exits 0 with a warning.

    The ledger cannot be read until the ingest's failure path starts; then it can.
    """
    store = _preallocated(tmp_path)
    numbered = len(ledger_entries(store))
    created: list[str] = []
    failed: list[str] = []
    real_create = FsspecFilesystem.create_if_absent

    def create(self: Any, uri: Any, *args: Any, **kwargs: Any) -> Any:
        landed = real_create(self, uri, *args, **kwargs)
        if "/.firecube/ledger/" in uri.path:
            created.append(uri.path)
        return landed

    monkeypatch.setattr(FsspecFilesystem, "create_if_absent", create)
    for name in ("read_bytes", "open", "read_snapshot"):
        real = getattr(FsspecFilesystem, name)

        def failing(self: Any, uri: Any, *a: Any, _real: Any = real, **k: Any) -> Any:
            mode = a[0] if a and isinstance(a[0], str) else "r"
            frames = traceback.extract_stack()
            reading = "/.firecube/ledger/" in uri.path and not set(mode) & set("wa")
            if reading and created and all(f.name != "register_run_failure" for f in frames):
                failed.append(uri.path)
                raise OSError("injected: the completion read-back failed")
            return _real(self, uri, *a, **k)

        monkeypatch.setattr(FsspecFilesystem, name, failing)

    result = _ingest(store)

    assert failed, "the read-back never failed"
    assert result.exit_code == 0, result.output
    assert re.search(r"warn", result.output, re.I), result.output
    assert [e["kind"] for e in ledger_entries(store)[numbered:]] == ["complete"]
    statuses = [json.loads(p.read_text())["status"] for p in (store / ".firecube/runs").glob("*/run.json")]  # fmt: skip
    assert set(statuses) == {"complete"} and _markers(store) == []


def test_clear_target_keeps_a_symlink_named_as_the_guard_and_never_follows_another(
    tmp_path: Path,
) -> None:
    """A guard file stays whatever it is; any other symlink goes, and what it points to stays."""
    outside = tmp_path / "outside"
    (outside / "dir").mkdir(parents=True)
    (outside / "dir" / "file").write_text("kept")
    (outside / "guard-target").write_text("kept")
    target = tmp_path / "restored.zarr"
    (target / "sub").mkdir(parents=True)
    (target / "sub" / ".firecube-claims.lock").symlink_to(outside / "guard-target")
    (target / "other").symlink_to(outside / "dir")

    clear_target(target, keep_run_id=None)

    assert (target / "sub" / ".firecube-claims.lock").is_symlink()
    assert not (target / "other").is_symlink() and not (target / "other").exists()
    assert (outside / "dir" / "file").read_text() == "kept"


@pytest.mark.slow
def test_admission_after_the_second_ingest_reads_no_older_run_record(tmp_path: Path) -> None:
    """On a store written by v0.1.8 the second new ingest writes data and admission reads no old run.json."""
    store = tmp_path / "cube.zarr"
    old = release_tree("v0.1.8")
    flags = ["--target", store.as_uri(), "--product-name", "p", *STORAGE]
    assert run_cli(old, "zarr", "preallocate", PLUGIN, *flags).returncode == 0
    assert _ingest(store, (0, 100)).exit_code == 0
    older = [p.name for p in (store / ".firecube/runs").iterdir()]
    data = lambda: {  # noqa: E731
        p: p.stat().st_mtime_ns for p in store.rglob("*") if ".firecube" not in p.parts
    }
    before = data()

    assert _ingest(store, (100, 200)).exit_code == 0

    assert data() != before
    pattern = "/runs/(" + "|".join(re.escape(name) for name in older) + ")/run.json$"
    assert admission_requests(store, "p").touching(pattern) == 0


@pytest.mark.slow
def test_store_written_by_v018_with_one_unfinished_run_is_refused(
    tmp_path: Path,
) -> None:
    """The first new writer on a v2 store refuses on the unfinished run its record shows."""
    store = tmp_path / "cube.zarr"
    old = release_tree("v0.1.8")
    flags = ["--target", store.as_uri(), "--product-name", "p", *STORAGE]
    assert run_cli(old, "zarr", "preallocate", PLUGIN, *flags).returncode == 0
    assert run_cli(old, *_ingest_args(store, (0, 100))).returncode == 0
    run_dir = next((store / ".firecube/runs").glob("*slot=0-100"))
    (run_dir / "events-00001.jsonl").unlink()
    record = json.loads((run_dir / "run.json").read_text())
    (run_dir / "run.json").write_text(json.dumps({**record, "status": "started"}))

    refused = _ingest(store, (0, 100))

    assert refused.exit_code != 0
    assert run_dir.name in refused.output


def _old_store(tmp_path: Path, fixture: str) -> Path:
    """A copy of the fixture store ``fixture``, written before the ledger layout existed."""
    store = tmp_path / "store.zarr"
    shutil.copytree(FIXTURES / fixture, store)
    return store


def test_run_started_between_another_writers_upgrade_scan_and_swap_stays_discoverable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second writer starts a run after the first finished its scan and before it swapped schema.json."""
    store = _old_store(tmp_path, "v018-minimal")
    first, second = (_manager(tmp_path, w, store.name, store.name) for w in ("w1", "w2"))
    reached: list[str] = []
    for name in WRITES:
        for cls in (FsspecFilesystem, FsspecAtomicWriter):
            real = getattr(cls, name, None)
            if real is not None:

                def barrier(self: Any, uri: Any, *a: Any, _real: Any = real, **k: Any) -> Any:
                    if re.search(r"/schema\.json$", uri.path) and not reached:
                        reached.append(uri.path)
                        second.record_run_started(**_rec(store, "late", store.name))
                    return _real(self, uri, *a, **k)

                monkeypatch.setattr(cls, name, barrier)

    first.record_run_started(**_rec(store, "first", store.name))

    assert reached, "no writer reached the write of schema.json"
    unfinished = second.unfinished_runs(product=store.name).runs
    assert sorted(run.run_id for run in unfinished) == ["first", "late", "run-started"]
    assert schema_doc(store)["layout"] == "ledger-v1"
    for manager in (first, second):
        manager.close()


def test_pending_run_at_upgrade_is_unfinished_after_its_window(tmp_path: Path) -> None:
    """A pending run.json at the first new writer's upgrade is still reported once it is damaged."""
    store = tmp_path / "cube.zarr"
    (store / ".firecube/runs/pending").mkdir(parents=True)
    (store / ".firecube/runs/pending/run.json").touch()
    binding = make_test_binding(tmp_path, product=store.name, label="p")
    manager = ChunkManager(binding=binding, workspace=tmp_path)
    record: dict[str, Any] = {"product": "p", "run_id": "first", "output_path": store.as_uri()}
    record |= {"output_format": "zarr", "size": 0, "meta": {}}
    manager.record_run_started(**record)
    manager.record_run_terminal(**record, status="complete")

    with patch("firecube.core.controlplane._run_state.time.time", return_value=time.time() + 121):
        fast = manager.unfinished_runs(product="p").runs
        full, _ = manager._scan_runs(product="p")
    manager.close()

    unfinished = [(r.run_id, r.status) for r in full if r.status != "complete"]
    assert unfinished == [("pending", "damaged")]
    assert [(r.run_id, r.status) for r in fast] == unfinished


def _archive_of(tmp_path: Path) -> Path:
    """A zip of a preallocated store, with an archived attempt marker injected."""
    source = _preallocated(tmp_path)
    archive = tmp_path / "made.zip"
    made = CliRunner().invoke(
        cli, ["archive", "create", "--target", source.as_uri(), "--archive", archive.as_uri()]
    )
    assert made.exit_code == 0, made.output
    with zipfile.ZipFile(archive, "a") as zf:
        zf.writestr(str(ATTEMPTS / "archived-run~1.json"), '{"run_id":"archived-run"}')
    return archive


def _restore_args(archive: Path, target: Path, overwrite: bool) -> list[str]:
    args = ["archive", "restore", "--archive", archive.as_uri(), "--target", target.as_uri()]
    return [*args, *(["--overwrite", "--yes-i-really-mean-it"] if overwrite else [])]


@pytest.mark.parametrize("overwrite", [False, True])
def test_restore_copies_no_archived_attempt_marker(tmp_path: Path, overwrite: bool) -> None:
    """A restored store holds no attempt marker of the archive, and the next writer runs."""
    archive = _archive_of(tmp_path)
    target = tmp_path / "restored.zarr"
    if overwrite:
        shutil.copytree(_preallocated(tmp_path / "old"), target)
    restored = CliRunner().invoke(cli, _restore_args(archive, target, overwrite))
    assert restored.exit_code == 0, restored.output

    assert _markers(target) == []
    assert _ingest(target).exit_code == 0


def test_restored_started_run_lists_started_is_not_unfinished_and_abandon_ends_it(
    tmp_path: Path,
) -> None:
    """The archive holds a started run, its marker and an `active/` leftover; the restore keeps the run.json."""
    archive, source = _archive_of(tmp_path), tmp_path / "cube.zarr"
    live = _manager(tmp_path, "live")
    live.record_run_started(**_rec(source, "live"))
    (source / ".firecube/active").mkdir()
    (source / ".firecube/active/live").write_text("{}")
    kept = (".firecube/runs/live/", ".firecube/attempts/live~", ".firecube/active/live")
    with zipfile.ZipFile(archive, "a") as zf:
        for path in filter(Path.is_file, (source / ".firecube").rglob("*")):
            if path.relative_to(source).as_posix().startswith(kept):
                zf.write(path, path.relative_to(source).as_posix())
    live.close()
    target = tmp_path / "restored.zarr"
    assert CliRunner().invoke(cli, _restore_args(archive, target, False)).exit_code == 0

    assert _markers(target) == [] and not (target / ".firecube/active").exists()
    restored = _manager(tmp_path, "restored", product="restored.zarr")
    statuses = lambda: [r.status for r in restored.list_runs(product="p") if r.run_id == "live"]  # noqa: E731
    assert statuses() == ["started"]
    assert restored.unfinished_runs(product="p").runs == ()
    restored.abandon_run(product="p", run_id="live", reason="restored without its attempt")
    assert statuses() == ["abandoned"]
    restored.close()
    assert _ingest(target).exit_code == 0


def test_restore_killed_after_clearing_the_target_keeps_its_marker_and_is_caught(
    tmp_path: Path,
) -> None:
    """clear_target keeps the restore's own marker, so the next writer refuses its unfinished run."""
    archive = _archive_of(tmp_path)
    target = tmp_path / "restored.zarr"
    shutil.copytree(_preallocated(tmp_path / "old"), target)
    patch = (
        "import os, firecube.core.archive.zip.archive as a;"
        "real = a.clear_target;"
        "a.clear_target = lambda *x, **k: (real(*x, **k), os._exit(99));"
        "from firecube.cli.main import cli; import sys; cli(sys.argv[1:], prog_name='firecube')"
    )
    args = _restore_args(archive, target, True)
    child = subprocess.run([sys.executable, "-c", patch, *args], capture_output=True, text=True)
    assert child.returncode == KILLED, child.stderr

    assert len(_markers(target)) == 1
    assert _markers(target)[0].startswith("archive-restore-")
    refused = _ingest(target)
    assert refused.exit_code != 0
    assert _markers(target)[0] in refused.output


def _s3_store(server: CountingMotoServer, tmp_path: Path, driver: str) -> tuple[ChunkManager, Any]:
    """A manager on an empty bucket of ``server``, and the boto3 client of that bucket."""
    client = boto3.client(
        "s3",
        endpoint_url=server.endpoint,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )
    client.create_bucket(Bucket="marker-bucket")
    manager = ChunkManager(
        binding=server.binding("marker-bucket", "p.zarr", driver=driver), workspace=tmp_path
    )
    return manager, client


def _record(run_id: str) -> dict[str, Any]:
    return {
        "product": "p",
        "run_id": run_id,
        "output_path": "s3://marker-bucket/p.zarr",
        "output_format": "zarr",
        "size": 0,
        "meta": {},
    }


def test_marked_s3_store_with_terminal_runs_reads_no_run_for_the_question(
    tmp_path: Path,
) -> None:
    """On S3 with fsspec the question about a store with only terminal runs lists no run."""
    with CountingMotoServer() as server:
        manager, _ = _s3_store(server, tmp_path, "fsspec")
        for run_id in ("one", "two"):
            manager.record_run_started(**_record(run_id))
            manager.record_run_terminal(**_record(run_id), status="complete")
        server.clear()

        answer = manager.unfinished_runs(product="p")
        manager.close()

    assert (answer.runs, answer.unreadable) == ((), ())
    assert server.count(r"\.firecube/runs/") == 0, server.requests


def test_obstore_store_reports_a_started_run_from_its_attempt_marker(
    tmp_path: Path,
) -> None:
    """On obstore the one flat marker key of a started run is listed, and the question reports it."""
    with CountingMotoServer() as server:
        manager, client = _s3_store(server, tmp_path, "obstore")
        manager.record_run_started(**_record("stuck"))
        listed = client.list_objects_v2(Bucket="marker-bucket", Prefix="p.zarr/.firecube/attempts/")

        unfinished = manager.unfinished_runs(product="p").runs
        manager.close()

    assert len(listed.get("Contents", [])) == 1
    assert [run.run_id for run in unfinished] == ["stuck"]


def test_layout_is_named_by_schema_json_and_no_store_mark_is_written(
    tmp_path: Path,
) -> None:
    """`schema.json` is `{"schema_version": "v3", "layout": "ledger-v1"}`; `active/` never exists."""
    store = _preallocated(tmp_path)
    write_intact_run(store, label="p", run_id="stuck", status="started")

    doc = schema_doc(store)
    assert (doc["schema_version"], doc["layout"]) == ("v3", "ledger-v1")
    assert not (store / ".firecube/active").exists()


def test_run_ids_that_look_like_the_old_mark_get_distinct_decodable_markers(
    tmp_path: Path,
) -> None:
    """Run ids `_mark.json`, `_x`, `%5Fmark.json` and `a~1` get four markers that name their run."""
    store = _preallocated(tmp_path)
    ids = ["_mark.json", "_x", "%5Fmark.json", "a~1"]
    for run_id in ids:
        write_intact_run(store, label="p", run_id=run_id, status="started")
    manager = _manager(tmp_path, "ws")

    unfinished = manager.unfinished_runs(product="p").runs
    manager.close()

    assert _markers(store) == sorted(ids)
    assert len(list((store / ATTEMPTS).glob("*.json"))) == len(ids)
    assert sorted(run.run_id for run in unfinished) == sorted(ids)


def test_another_writers_question_reports_a_resume_that_continues_a_failed_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While `resume_existing` continues a run recorded as failed, the run is unfinished.

    The ingest asks nothing itself. When the resumed run publishes its first non-terminal
    `run.json`, the attempt marker of `redo` must already exist, and a second manager asks
    the question right after that publication.
    """
    store = _preallocated(tmp_path)
    record: dict[str, Any] = {"product": "p", "run_id": "redo", "output_path": store.as_uri()}
    record |= {"output_format": "zarr", "size": 0, "meta": {}}
    binding = make_test_binding(tmp_path, product=store.name, label="p")
    manager = ChunkManager(binding=binding, workspace=tmp_path / "ws-failed")
    manager.record_run_started(**record)
    manager.record_run_failed(**record, error="boom")
    manager.close()
    assert "redo" not in _markers(store), "a failed run keeps no marker"

    asked: list[list[str]] = []
    marker_first: list[bool] = []

    for name in ("create_if_absent", "compare_replace"):  # the only writes of a run.json
        real = getattr(FsspecFilesystem, name)

        def ask_after_first_publication(
            self: Any, uri: Any, *a: Any, _real: Any = real, **k: Any
        ) -> Any:
            first = uri.path.endswith("/runs/redo/run.json") and not asked  # a[-1] is the data
            first = first and json.loads(a[-1])["status"] == "started"
            if first:
                marker_first.append("redo" in _markers(store))
            out = _real(self, uri, *a, **k)
            if first:
                other = ChunkManager(binding=binding, workspace=tmp_path / "ws-other")
                asked.append([run.run_id for run in other.unfinished_runs(product="p").runs])
                other.close()
            return out

        monkeypatch.setattr(FsspecFilesystem, name, ask_after_first_publication)
    # A retried pod reuses its run id; the CLI offers no flag for it, so the id is fixed here.
    monkeypatch.setattr("firecube._api.ingest.ensure_run_id", lambda **_: "redo")
    args = _ingest_args(store)[:-4]  # without the slot range, so the run id stays as fixed
    result = CliRunner().invoke(cli, [*args, "--option", "resume_existing=true"])

    assert result.exit_code == 0, result.output
    assert marker_first == [True], "the marker must exist before the first non-terminal run.json"
    assert asked == [["redo"]], "the continued run must be reported while it runs"
    assert "redo" not in _markers(store)


def test_abandoned_live_run_stays_a_tombstone_and_its_completion_is_void(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An abandon leaves the live attempt's marker as a tombstone that its heartbeat keeps.

    The question keeps reporting the run until its attempt exits or the sweep retires it, and
    the late completion changes nothing: `run.json` stays abandoned.
    """
    monkeypatch.setitem(cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__), "heartbeat_threshold_s", 0.0)  # fmt: skip
    store = tmp_path / "cube.zarr"
    live, other = _manager(tmp_path, "live"), _manager(tmp_path, "other")
    live.record_run_started(**_rec(store, "live"))

    other.abandon_run(product="p", run_id="live", reason="r")

    assert [bool(marker["tomb"]) for marker in attempt_markers(store)] == [True]
    with contextlib.suppress(Exception):
        _cover(live, "live", "b", 0)  # the live attempt writes again: its next heartbeat
    assert [run.run_id for run in other.unfinished_runs(product="p").runs] == ["live"]
    assert [bool(marker["tomb"]) for marker in attempt_markers(store)] == [True]
    with pytest.raises(RunAlreadyTerminalError):
        live.record_run_terminal(**_rec(store, "live"), status="complete")
    assert json.loads((store / ".firecube/runs/live/run.json").read_text())["status"] == "abandoned"
    for manager in (live, other):
        manager.close()


def test_two_attempts_of_one_run_id_neither_hide_nor_overwrite_each_other(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The restart's segments survive the old attempt's flush, and the old attempt's end hides nothing."""
    monkeypatch.setitem(cast(dict[str, Any], RunEventWriter.__init__.__kwdefaults__), "segment_size", 1)  # fmt: skip
    store = tmp_path / "cube.zarr"
    old, new, asker = (_manager(tmp_path, name) for name in ("old", "new", "asker"))

    def segments() -> dict[str, bytes]:
        return {p.name: p.read_bytes() for p in (store / ".firecube/runs/dup").glob("events-*")}

    old.record_run_started(**_rec(store, "dup"))
    _cover(old, "dup", "old-0", 0)
    new.record_run_started(**_rec(store, "dup"))  # the restart
    _cover(new, "dup", "new-0", 10)
    before = segments()

    with contextlib.suppress(Exception):
        _cover(old, "dup", "old-1", 20)  # the old attempt flushes after the restart
    assert {name: segments().get(name) for name in before} == before

    with contextlib.suppress(Exception):
        old.record_run_terminal(**_rec(store, "dup"), status="failed")  # the first attempt to end
    assert [run.run_id for run in asker.unfinished_runs(product="p").runs] == ["dup"]
    new.record_run_terminal(**_rec(store, "dup"), status="complete")
    spans = asker.list_spans(product="p", chunk_type="span")
    assert [span.slot_ranges for span in spans] == [((10, 11),)]
    for manager in (old, new, asker):
        manager.close()


def test_complete_run_with_a_damaged_run_json_stays_complete_and_readable(
    tmp_path: Path,
) -> None:
    """The entry of a completed run, not its `run.json`, decides that it is complete."""
    store = tmp_path / "cube.zarr"
    writer, reader = _manager(tmp_path, "writer"), _manager(tmp_path, "reader")
    writer.record_run_started(**_rec(store, "ok"))
    _cover(writer, "ok", "b", 3)
    writer.record_run_terminal(**_rec(store, "ok"), status="complete")
    damage_run(store / ".firecube/runs/ok", "run_json_not_json_with_segments")

    assert [(run.run_id, run.status) for run in reader.list_runs(product="p")] == [
        ("ok", "complete")
    ]
    assert [s.slot_ranges for s in reader.list_spans(product="p", chunk_type="span")] == [((3, 4),)]
    assert list(reader.unfinished_runs(product="p").runs) == []
    for manager in (writer, reader):
        manager.close()


def test_a_nested_run_id_is_reported_alike_by_the_question_and_the_listing(
    tmp_path: Path,
) -> None:
    """The run `parent/child` is one flat marker, and the marker question and the full listing name it."""
    store = tmp_path / "cube.zarr"
    write_intact_run(store, label="p", run_id="parent/child", status="started")
    manager = _manager(tmp_path, "ws")

    assert [run.run_id for run in manager.unfinished_runs(product="p").runs] == ["parent/child"]
    assert [run.run_id for run in manager.list_runs(product="p")] == ["parent/child"]
    assert all(path.is_file() for path in (store / ATTEMPTS).iterdir())
    manager.close()


@pytest.mark.parametrize("failing_prefix", ["active", "attempts"])
def test_failed_listing_of_a_marker_prefix_never_leaves_the_store_upgraded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing_prefix: str
) -> None:
    """While the marker listing fails the upgrade commits nothing; once it works the next writer upgrades.

    Phase one injects the failure. When it fired, `schema.json` must still be the old layout, the
    old markers must stay, and the unfinished runs must be untouched, whatever the writer did with
    the error. Only then is the injection cleared and the recovery checked.
    """
    store = _old_store(tmp_path, "branch-layout")
    firecube = store / ".firecube"
    unfinished = ("run-started", "run-damaged")
    records = {r: (firecube / "runs" / r / "run.json").read_bytes() for r in unfinished}
    old_schema = (firecube / "schema.json").read_bytes()
    fired: list[str] = []
    failing = [True]
    for name in ("ls", "find"):
        real = getattr(FsspecFilesystem, name)

        def listing(self: Any, uri: Any, *a: Any, _real: Any = real, **k: Any) -> Any:
            if failing and re.search(rf"/\.firecube/{failing_prefix}/?$", uri.path):
                fired.append(uri.path)
                raise OSError("injected")
            return _real(self, uri, *a, **k)

        monkeypatch.setattr(FsspecFilesystem, name, listing)

    with contextlib.suppress(Exception):
        _manager(tmp_path, "w1", store.name, store.name).record_run_started(
            **_rec(store, "during", store.name)
        )

    # A writer must list `active/` to retire the old markers; `attempts/` it may never list.
    assert fired or failing_prefix == "attempts", "the injected listing failure never fired"
    if fired:
        assert (firecube / "schema.json").read_bytes() == old_schema, "the upgrade committed"
        assert {p.name for p in (firecube / "active").glob("run-*")} == set(unfinished)
    assert {r: (firecube / "runs" / r / "run.json").read_bytes() for r in unfinished} == records

    failing.clear()
    after = _manager(tmp_path, "w2", store.name, store.name)
    after.record_run_started(**_rec(store, "after", store.name))

    assert schema_doc(store)["layout"] == "ledger-v1"
    assert not (firecube / "active").exists()
    assert {"run-started", "run-damaged"} <= set(_markers(store))
    assert set(unfinished) <= {run.run_id for run in after.unfinished_runs(product=store.name).runs}
    assert {r: (firecube / "runs" / r / "run.json").read_bytes() for r in unfinished} == records
    after.close()


def test_store_deleted_during_the_upgrade_scan_is_not_recreated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A `.firecube/` removed after the upgrade scan listed `runs/` stays removed."""
    store = _old_store(tmp_path, "v018-minimal")
    scanned: list[str] = []
    for name in ("ls", "find"):
        real = getattr(FsspecFilesystem, name)

        def listing(self: Any, uri: Any, *a: Any, _real: Any = real, **k: Any) -> Any:
            found = _real(self, uri, *a, **k)
            if re.search(r"/\.firecube/runs/?$", uri.path) and not scanned:
                scanned.append(uri.path)
                shutil.rmtree(store / ".firecube")
            return found

        monkeypatch.setattr(FsspecFilesystem, name, listing)

    with contextlib.suppress(Exception):
        _manager(tmp_path, "w1", store.name, store.name).record_run_started(
            **_rec(store, "during", store.name)
        )

    assert scanned, "no writer listed runs/"
    assert not (store / ".firecube").exists()


def _run_statuses(tmp_path: Path, fragment: str) -> dict[str, str]:
    """The status of each run of product ``p`` whose id holds ``fragment``, read by a fresh manager."""
    reader = _manager(tmp_path, "reader")
    statuses = {r.run_id: r.status for r in reader.list_runs(product="p") if fragment in r.run_id}
    reader.close()
    return statuses


def _held_claims(tmp_path: Path) -> list[str]:
    reader = _manager(tmp_path, "claims")
    domains = [claim.domain for claim in reader.held_claims(product="p")]
    reader.close()
    return domains


@pytest.mark.parametrize(
    ("action", "exit_code"), [("sigint", 130), ("sigterm", 143)], ids=["ctrl-c", "sigterm"]
)
def test_an_interrupted_ingest_records_its_run_failed_and_frees_the_next_start(
    tmp_path: Path, action: str, exit_code: int
) -> None:
    """Ctrl-C and SIGTERM during the first batch end the run `failed`, with no marker and no claim."""
    store = _preallocated(tmp_path)
    first_write = "firecube.core.zarr.region_writer:RegionZarrWriter.write_1d"

    child = run_command(
        _ingest_args(store), window="mid_write", action=action, writes=[first_write],
        mid_write=1, timeout=120,
    )  # fmt: skip

    assert child.returncode == exit_code, child.stderr[-1500:]
    assert list(_run_statuses(tmp_path, "slot=0-100").values()) == ["failed"]
    assert _markers(store) == []
    assert _held_claims(tmp_path) == []
    successor = CliRunner().invoke(cli, [*_ingest_args(store), "--option", "resume_existing=true"])
    assert successor.exit_code == 0, successor.output


HELD_PLUGIN = "held_batch_test_plugin"
# Child-side witnesses, written into $FIRECUBE_TEST_HOLD_DIR: `draining` once an interrupted
# thread pool has cancelled its queued work and is about to join its running workers,
# `recorded-failed` once a run has been recorded failed.
_WITNESSES = """\
import concurrent.futures, os, sys
from pathlib import Path
from firecube.core.controlplane.manager import ChunkManager
_gate = Path(os.environ["FIRECUBE_TEST_HOLD_DIR"])
_shutdown = concurrent.futures.ThreadPoolExecutor.shutdown
def _draining(self, wait=True, *, cancel_futures=False):
    interrupted = sys.exc_info()[0] is not None
    _shutdown(self, wait=False, cancel_futures=cancel_futures)
    if wait:
        if interrupted:
            (_gate / "draining").touch()
        for thread in list(self._threads):
            thread.join()
concurrent.futures.ThreadPoolExecutor.shutdown = _draining
_failed = ChunkManager.record_run_failed
def _recording(self, *args, **kwargs):
    try:
        return _failed(self, *args, **kwargs)
    finally:
        (_gate / "recorded-failed").touch()
ChunkManager.record_run_failed = _recording
"""
HELD_CHILD = (
    _WITNESSES
    + """\
import importlib
from firecube.ingestor.runtime.engine import PipelineRunner
_run_batch = PipelineRunner._run_batch_with_context
def _finished(ingestor, batch, *args, **kwargs):
    try:
        return _run_batch(ingestor, batch, *args, **kwargs)
    finally:
        (_gate / f"finished-{min(batch.items)}").touch()
PipelineRunner._run_batch_with_context = staticmethod(_finished)
importlib.import_module(sys.argv[1])
from firecube.cli.main import cli
cli(sys.argv[2:], prog_name="firecube")
"""
)


def _await_witness(hold: Path, child: Any, *names: str) -> str:
    """Wait at most 60 s for the first of the files ``names`` in ``hold``, or for the child to exit.

    A child that exits without a witness is judged by the exit code and the store assertions.
    """
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for name in names:
            if (hold / name).exists():
                return name
        if child.poll() is not None:
            return "exited"
        time.sleep(0.05)
    raise AssertionError(f"none of {names} appeared in the child")


@register_ingestor(HELD_PLUGIN)
class _HeldBatchIngestor(DirectZarrCapableTestIngestor):
    """Holds each batch that starts below item 20 until ``release-<first item>`` exists in $HOLD_DIR."""

    def build_write_intents(self, batch: Any, ctx: PluginContext) -> Any:
        gate = os.environ.get("FIRECUBE_TEST_HOLD_DIR")
        if gate and min(batch.items) < 20:
            Path(gate, f"held-{min(batch.items)}").touch()
            deadline = time.monotonic() + 120
            release = Path(gate, f"release-{min(batch.items)}")
            while not release.exists() and time.monotonic() < deadline:
                time.sleep(0.05)
            if not release.exists():
                Path(gate, f"expired-{min(batch.items)}").touch()
        return super().build_write_intents(batch, ctx)


def test_an_interrupted_ingest_records_failed_only_after_its_batches_in_flight_stop(
    tmp_path: Path,
) -> None:
    """With two workers busy and eight batches queued, the run stays started until the held batches end.

    The first held batch is released and writes its slots while the second is still held: the
    run must stay `started` with its marker, and the product stays refused. The queued batches
    must never start, so their slots stay unwritten, and only then is the run `failed` and the
    product free for the next start.
    """
    store = _preallocated(tmp_path)
    hold = tmp_path / "hold"
    hold.mkdir()
    args = _ingest_args(store, (0, 100), plugin=HELD_PLUGIN)
    resume = [*args, "--option", "resume_existing=true"]
    env = {**os.environ, "FIRECUBE_TEST_HOLD_DIR": str(hold)}
    child = subprocess.Popen(
        [sys.executable, "-c", HELD_CHILD, __name__, *args, "--option", "pipeline_workers=2"],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )  # fmt: skip
    try:
        deadline = time.monotonic() + 60
        while len(list(hold.glob("held-*"))) < 2 and child.poll() is None:
            assert time.monotonic() < deadline, "two batches were never in flight"
            time.sleep(0.05)
        assert child.poll() is None, child.communicate()[0][-1500:]

        child.send_signal(signal.SIGINT)
        _await_witness(hold, child, "draining", "recorded-failed")
        refused = CliRunner().invoke(cli, args)
        statuses = list(_run_statuses(tmp_path, "slot=0-100").values())

        (hold / "release-0").touch()  # only the first held batch ends; the second stays held
        deadline = time.monotonic() + 60
        written = np.arange(5, 10)
        first = zarr.open_array(store=store.as_posix(), path="data/data", mode="r")
        while not np.all(np.asarray(first[5:10, 0]) == written) and child.poll() is None:
            assert time.monotonic() < deadline, "the first held batch never wrote its slots"
            time.sleep(0.05)
        _await_witness(hold, child, "finished-0")
        still_refused = CliRunner().invoke(cli, args)
        still = list(_run_statuses(tmp_path, "slot=0-100").values()), _markers(store)

        (hold / "release-10").touch()
        output, _ = child.communicate(timeout=60)
    finally:
        for name in ("release-0", "release-10"):
            (hold / name).touch()
        if child.poll() is None:
            child.kill()
            child.wait()

    assert not list(hold.glob("expired-*")), "a held batch ran out its hold"
    assert refused.exit_code != 0 and statuses == ["started"], refused.output
    assert still_refused.exit_code != 0 and still[0] == ["started"], still_refused.output
    assert len(still[1]) == 1, "the marker went while a batch was still in flight"
    assert child.returncode == 130, output[-1500:]
    data = np.asarray(zarr.open_array(store=store.as_posix(), path="data/data", mode="r")[:])
    assert not np.any(data[20:100, 0] == np.arange(20, 100)), "a queued batch wrote its slots"
    assert list(_run_statuses(tmp_path, "slot=0-100").values()) == ["failed"]
    assert _markers(store) == []
    admitted = CliRunner().invoke(cli, resume)
    assert admitted.exit_code == 0, admitted.output


HELD_WRITE_CHILD = (
    _WITNESSES
    + """\
import asyncio, functools, re, time
from zarr.storage import LocalStore
real_set = LocalStore.set
@functools.wraps(real_set)
async def hooked_set(self, key, *args, **kwargs):
    if re.fullmatch(r"data/data/c/\\d+/\\d+", key) and not (_gate / "held").exists():
        (_gate / "held").touch()
        deadline = time.monotonic() + 120
        while not (_gate / "release").exists() and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        if not (_gate / "release").exists():
            (_gate / "expired").touch()
    return await real_set(self, key, *args, **kwargs)
LocalStore.set = hooked_set
from firecube.cli.main import cli
cli(sys.argv[1:], prog_name="firecube")
"""
)


@pytest.mark.parametrize(
    ("action", "exit_code"),
    [(signal.SIGINT, 130), (signal.SIGTERM, 143)],
    ids=["ctrl-c", "sigterm"],
)
def test_an_interrupted_sequential_ingest_records_failed_only_after_its_payload_write_lands(
    tmp_path: Path, action: signal.Signals, exit_code: int
) -> None:
    """A signal that unwinds the sequential run while a chunk write is still outstanding records nothing yet.

    The write is held on zarr's IO thread. The run stays `started` with its marker and refuses
    every successor until the write lands; only then is it `failed` and the product free.
    """
    store = _preallocated(tmp_path)
    hold = tmp_path / "hold"
    hold.mkdir()
    args = _ingest_args(store)
    env = {**os.environ, "FIRECUBE_TEST_HOLD_DIR": str(hold)}
    child = subprocess.Popen(
        [sys.executable, "-c", HELD_WRITE_CHILD, *args],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )  # fmt: skip
    try:
        deadline = time.monotonic() + 60
        while not (hold / "held").exists() and child.poll() is None:
            assert time.monotonic() < deadline, "the payload write was never held"
            time.sleep(0.05)
        assert child.poll() is None, child.communicate()[0][-1500:]

        child.send_signal(action)
        _await_witness(hold, child, "draining", "recorded-failed")
        held = list(_run_statuses(tmp_path, "slot=0-100").values()), _markers(store)
        plain = CliRunner().invoke(cli, args)
        resumed = CliRunner().invoke(cli, [*args, "--option", "resume_existing=true"])

        (hold / "release").touch()
        output, _ = child.communicate(timeout=60)
    finally:
        (hold / "release").touch()
        if child.poll() is None:
            child.kill()
            child.wait()

    assert not (hold / "expired").exists(), "the held write ran out its hold"
    assert held[0] == ["started"], f"the run was recorded while its write was outstanding: {held}"
    assert len(held[1]) == 1, "the marker went while the write was outstanding"
    assert plain.exit_code != 0, plain.output
    assert resumed.exit_code != 0, resumed.output
    assert child.returncode == exit_code, output[-1500:]
    assert (store / "data/data/c/0/0").is_file(), "the held chunk write never landed"
    assert list(_run_statuses(tmp_path, "slot=0-100").values()) == ["failed"]
    assert _markers(store) == []
    admitted = CliRunner().invoke(cli, [*args, "--option", "resume_existing=true"])
    assert admitted.exit_code == 0, admitted.output


HELD_STARTUP_WRITE_CHILD = HELD_WRITE_CHILD.replace(
    'r"data/data/c/\\d+/\\d+"', 'r"data/data/zarr\\.json"'
)
assert HELD_STARTUP_WRITE_CHILD != HELD_WRITE_CHILD


@pytest.mark.parametrize(
    ("action", "exit_code"),
    [(signal.SIGINT, 130), (signal.SIGTERM, 143)],
    ids=["ctrl-c", "sigterm"],
)
def test_an_interrupted_ingest_records_failed_only_after_its_startup_write_lands(
    tmp_path: Path, action: signal.Signals, exit_code: int
) -> None:
    """A signal during the startup schema creation records nothing until the metadata write lands.

    The target is not preallocated, so the ingest itself creates ``data/data/zarr.json``. That
    write is held on zarr's IO thread. While it is held the run stays `started` with its marker
    and refuses every successor; a successor admitted before the write lands would see its array
    metadata replaced by the late write.
    """
    store = tmp_path / "cube.zarr"
    hold = tmp_path / "hold"
    hold.mkdir()
    args = _ingest_args(store)
    env = {**os.environ, "FIRECUBE_TEST_HOLD_DIR": str(hold)}
    child = subprocess.Popen(
        [sys.executable, "-c", HELD_STARTUP_WRITE_CHILD, *args],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )  # fmt: skip
    try:
        deadline = time.monotonic() + 60
        while not (hold / "held").exists() and child.poll() is None:
            assert time.monotonic() < deadline, "the startup metadata write was never held"
            time.sleep(0.05)
        assert child.poll() is None, child.communicate()[0][-1500:]

        child.send_signal(action)
        _await_witness(hold, child, "draining", "recorded-failed")
        held = list(_run_statuses(tmp_path, "slot=0-100").values()), _markers(store)
        plain = CliRunner().invoke(cli, args)
        resumed = CliRunner().invoke(cli, [*args, "--option", "resume_existing=true"])

        (hold / "release").touch()
        output, _ = child.communicate(timeout=60)
    finally:
        (hold / "release").touch()
        if child.poll() is None:
            child.kill()
            child.wait()

    assert not (hold / "expired").exists(), "the held write ran out its hold"
    assert held[0] == ["started"], f"the run was recorded while its write was outstanding: {held}"
    assert len(held[1]) == 1, "the marker went while the write was outstanding"
    assert plain.exit_code != 0, plain.output
    assert resumed.exit_code != 0, resumed.output
    assert child.returncode == exit_code, output[-1500:]
    assert (store / "data/data/zarr.json").is_file(), "the held metadata write never landed"
    assert list(_run_statuses(tmp_path, "slot=0-100").values()) == ["failed"]
    assert _markers(store) == []
    admitted = CliRunner().invoke(cli, [*args, "--option", "resume_existing=true"])
    assert admitted.exit_code == 0, admitted.output
    array = zarr.open_array(store=store.as_posix(), path="data/data", mode="r")
    assert np.asarray(array[:20, 0]).tolist() == list(range(20))
