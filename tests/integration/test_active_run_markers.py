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

"""Active-run markers have their own crash windows, fallbacks and upgrade path.

No other module covers `.firecube/active/<run_id>` and the store mark `.firecube/active/_mark.json`.
Every assertion reads files under `.firecube`, exit codes or request counts. The right answer
to "is any run unfinished or damaged?" is the answer of the full scan, so a test breaks the
markers and compares the next writer with a copy of the store that has none.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from unittest.mock import patch

import boto3
import pytest
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import run_id_of_active_marker
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
from tests.helpers.older_release import release_tree, run_cli
from tests.helpers.runs import write_intact_run
from tests.helpers.storage import make_test_binding
from tests.unit._helpers.counting_fs import CountingMotoServer, admission_requests

pytestmark = pytest.mark.integration

PLUGIN = "direct_zarr_capable_test_plugin"
KILLED = 99
STORAGE = ["--storage-type", "local", "--storage-driver", "fsspec", "--write-mode", "direct"]
MARK = Path(".firecube/active/_mark.json")
MARKERS = Path(".firecube/active")
WRITES = ("create_if_absent", "write_atomic", "replace_atomic", "compare_replace", "publish_atomic")

_KILL_CHILD = """\
import functools, json, os, re, sys
from firecube.core.filesystem.fsspec_backend import FsspecAtomicWriter, FsspecFilesystem
spec = json.loads(sys.argv[1])
def hook(cls, name):
    real = getattr(cls, name)
    @functools.wraps(real)
    def hooked(self, uri, *args, **kwargs):
        mode = args[0] if args else kwargs.get("mode", "rb")
        if re.search(spec["path"], uri.path) and (name != "open" or set(mode) & set("wa")):
            os._exit(99)
        return real(self, uri, *args, **kwargs)
    setattr(cls, name, hooked)
for name in spec["methods"]:
    for cls in (FsspecFilesystem, FsspecAtomicWriter):
        if hasattr(cls, name):
            hook(cls, name)
from firecube.cli.main import cli
cli(spec["args"], prog_name="firecube")
"""


def _ingest_args(store: Path, slots: tuple[int, int] = (0, 100)) -> list[str]:
    argv = ["ingest", PLUGIN, "--input-data", "file:///tmp", "--option", "no_progress=true"]
    target = ["--target", store.as_uri(), "--product-name", "p", *STORAGE]
    return [*argv, *target, "--slot-start", str(slots[0]), "--slot-end", str(slots[1])]


def _ingest(store: Path, slots: tuple[int, int] = (0, 100)) -> Any:
    return CliRunner().invoke(cli, _ingest_args(store, slots))


def _kill_ingest(store: Path, methods: tuple[str, ...], path: str) -> int:
    spec = {"args": _ingest_args(store), "methods": methods, "path": path}
    return subprocess.run(
        [sys.executable, "-c", _KILL_CHILD, json.dumps(spec)], capture_output=True, text=True
    ).returncode


def _preallocated(tmp_path: Path) -> Path:
    store = tmp_path / "cube.zarr"
    target = ["--target", store.as_uri(), "--product-name", "p", *STORAGE]
    assert CliRunner().invoke(cli, ["zarr", "preallocate", PLUGIN, *target]).exit_code == 0
    return store


def _markers(store: Path) -> list[str]:
    return sorted(p.name for p in (store / MARKERS).glob("*") if p.name != MARK.name)


def _unmark(store: Path) -> None:
    shutil.rmtree(store / MARKERS, ignore_errors=True)


def _verdict(result: Any, run_ids: list[str]) -> tuple[int, list[str]]:
    return result.exit_code, [run_id for run_id in run_ids if run_id in result.output]


def _unmarked_copy(store: Path) -> Path:
    """A copy of ``store`` without marker or mark: a writer on it can only run the full scan."""
    copy = store.with_name("reference.zarr")
    shutil.copytree(store, copy)
    _unmark(copy)
    return copy


@pytest.mark.parametrize(
    ("window", "methods", "path"),
    [
        ("marker_before_start_event", ("open", *WRITES), r"slot=0-100/events-"),
        ("terminal_event_before_marker_removal", ("rm", "compare_delete"), r"/\.firecube/active/"),
        ("upgrade_scan_before_mark", WRITES, r"/\.firecube/active/_mark\.json$"),
    ],
)
def test_next_writer_after_a_kill_answers_as_the_full_scan_does(
    tmp_path: Path, window: str, methods: tuple[str, ...], path: str
) -> None:
    """A kill inside the marker protocol never makes the next writer miss an unfinished run."""
    store = _preallocated(tmp_path)
    if window == "upgrade_scan_before_mark":
        write_intact_run(store, label="p", run_id="stuck", status="started")
        _unmark(store)

    assert _kill_ingest(store, methods, path) == KILLED

    assert (
        ("stuck" in _markers(store))
        if window == "upgrade_scan_before_mark"
        else len(_markers(store)) == 1
    )
    assert (store / MARK).exists() is (window != "upgrade_scan_before_mark")
    ids = [p.name for p in (store / ".firecube/runs").iterdir()]
    reference = _unmarked_copy(store)
    next_writer = _ingest(store, (100, 200))
    assert _verdict(next_writer, ids) == _verdict(_ingest(reference, (100, 200)), ids)
    if window == "upgrade_scan_before_mark":
        assert next_writer.exit_code != 0
        assert "stuck" in next_writer.output
        assert (store / MARK).exists()


@pytest.mark.parametrize(
    ("broken", "unfinished"),
    [
        ("active_directory_deleted", True),
        ("active_directory_deleted", False),
        ("listing_fails", True),
        ("listing_fails", False),
        ("marker_unreadable", True),
    ],
)
def test_marked_store_with_broken_markers_gives_the_full_scan_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, broken: str, unfinished: bool
) -> None:
    """A missing, failing or unreadable marker never reads as "no unfinished run"."""
    store = _preallocated(tmp_path)
    if unfinished:
        write_intact_run(store, label="p", run_id="stuck", status="started")
    assert (store / MARK).exists()
    assert _markers(store) == (["stuck"] if unfinished else [])
    fired: list[str] = []
    if broken == "active_directory_deleted":
        shutil.rmtree(store / MARKERS, ignore_errors=True)
    else:
        # The listing fails every time; the marked run's run.json fails once, so only the
        # fallback's own read of it succeeds.
        methods, pattern = {
            "listing_fails": (("ls", "find"), r"/\.firecube/active/?$"),
            "marker_unreadable": (
                ("open", "read_bytes", "read_snapshot"),
                r"/runs/stuck/run\.json$",
            ),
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

    if broken != "active_directory_deleted":
        assert fired, "the injected failure never fired"
    assert (result.exit_code != 0) is unfinished, result.output
    assert ("stuck" in result.output) is unfinished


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
def test_store_written_by_v018_with_one_unfinished_run_is_refused_then_marked(
    tmp_path: Path,
) -> None:
    """The first new writer refuses as the full scan does, and leaves the mark and one marker."""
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
    assert (store / MARK).exists()
    assert _markers(store) == [run_dir.name]


def test_run_started_between_another_writers_upgrade_scan_and_mark_stays_discoverable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second writer starts a run after the first finished its scan and before it wrote the mark."""
    store = _preallocated(tmp_path)
    write_intact_run(store, label="p", run_id="stuck", status="started")
    _unmark(store)
    scanned, proceed, blocked = threading.Event(), threading.Event(), []
    for name in (*WRITES, "open"):
        for cls in (FsspecFilesystem, FsspecAtomicWriter):
            real = getattr(cls, name, None)
            if real is not None:

                def barrier(
                    self: Any, uri: Any, *a: Any, _real: Any = real, _n: str = name, **k: Any
                ) -> Any:
                    mode = a[0] if a and isinstance(a[0], str) else "r"
                    writing = _n != "open" or set(mode) & set("wa")
                    if writing and not blocked and re.search(r"active/_mark\.json$", uri.path):
                        blocked.append(uri.path)
                        scanned.set()
                        proceed.wait(20)
                    return _real(self, uri, *a, **k)

                monkeypatch.setattr(cls, name, barrier)

    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(_ingest, store, (0, 100))
        while not (scanned.is_set() or first.done()):
            time.sleep(0.05)
        try:
            assert scanned.is_set(), "no writer reached the write of the mark"
            write_intact_run(store, label="p", run_id="late", status="started")
        finally:
            proceed.set()
        first.result()

    assert (store / MARK).exists() and _markers(store) == ["late", "stuck"]
    for gone, left in (("late", "stuck"), ("stuck", None)):
        flags = ["--target", store.as_uri(), "--run-id", gone, "--reason", "r"]
        CliRunner().invoke(cli, ["chunks", "runs", "abandon", *flags, "--yes-i-really-mean-it"])
        result = _ingest(store, (100, 200))
        assert (result.exit_code != 0 and left in result.output) if left else result.exit_code == 0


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
    """A zip of a preallocated store, with an archived mark and an archived marker injected."""
    source = _preallocated(tmp_path)
    archive = tmp_path / "made.zip"
    made = CliRunner().invoke(
        cli, ["archive", "create", "--target", source.as_uri(), "--archive", archive.as_uri()]
    )
    assert made.exit_code == 0, made.output
    with zipfile.ZipFile(archive, "a") as zf:
        zf.writestr(str(MARK), "{}")
        zf.writestr(str(MARKERS / "archived-run"), "")
    return archive


def _restore_args(archive: Path, target: Path, overwrite: bool) -> list[str]:
    args = ["archive", "restore", "--archive", archive.as_uri(), "--target", target.as_uri()]
    return [*args, *(["--overwrite", "--yes-i-really-mean-it"] if overwrite else [])]


@pytest.mark.parametrize("overwrite", [False, True])
def test_restore_copies_no_archived_mark_or_marker_and_the_next_writer_upgrades(
    tmp_path: Path, overwrite: bool
) -> None:
    """A restored store is unmarked, so the next writer runs the full scan and marks it."""
    archive = _archive_of(tmp_path)
    target = tmp_path / "restored.zarr"
    if overwrite:
        shutil.copytree(_preallocated(tmp_path / "old"), target)
    restored = CliRunner().invoke(cli, _restore_args(archive, target, overwrite))
    assert restored.exit_code == 0, restored.output

    assert not (target / MARK).exists()
    assert _markers(target) == []
    assert _ingest(target).exit_code == 0
    assert (target / MARK).exists()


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
    assert os.path.exists(target / MARK)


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


def test_symptom_s1_marked_s3_store_with_terminal_runs_reads_no_run_for_the_question(
    tmp_path: Path,
) -> None:
    """On S3 with fsspec the question about a marked store with only terminal runs lists no run."""
    with CountingMotoServer() as server:
        manager, _ = _s3_store(server, tmp_path, "fsspec")
        manager.unfinished_runs(product="p", upgrade=True)
        for run_id in ("one", "two"):
            manager.record_run_started(**_record(run_id))
            manager.record_run_terminal(**_record(run_id), status="complete")
        server.clear()

        answer = manager.unfinished_runs(product="p")
        manager.close()

    assert (answer.runs, answer.unreadable) == ((), ())
    assert server.count(r"\.firecube/runs/") == 0, server.requests


def test_symptom_s2_obstore_store_with_its_active_prefix_deleted_still_reports_the_run(
    tmp_path: Path,
) -> None:
    """An emptied `.firecube/active/` on obstore is no mark, so the full scan finds the started run."""
    with CountingMotoServer() as server:
        manager, client = _s3_store(server, tmp_path, "obstore")
        manager.unfinished_runs(product="p", upgrade=True)
        manager.record_run_started(**_record("stuck"))
        keys = client.list_objects_v2(Bucket="marker-bucket", Prefix="p.zarr/.firecube/active/")[
            "Contents"
        ]
        client.delete_objects(
            Bucket="marker-bucket", Delete={"Objects": [{"Key": k["Key"]} for k in keys]}
        )

        unfinished = manager.unfinished_runs(product="p").runs
        manager.close()

    assert [run.run_id for run in unfinished] == ["stuck"]


def test_symptom_s3_mark_is_a_document_in_the_marker_prefix_and_active_json_is_never_written(
    tmp_path: Path,
) -> None:
    """The mark is `.firecube/active/_mark.json` holding the v2 document, never `active.json`."""
    store = _preallocated(tmp_path)
    write_intact_run(store, label="p", run_id="stuck", status="started")

    mark = store / ".firecube/active/_mark.json"
    assert mark.is_file(), sorted(p.name for p in (store / ".firecube").rglob("active*"))
    assert json.loads(mark.read_text()) == {"schema_version": "v2"}
    assert not (store / ".firecube/active.json").exists()


def test_symptom_s4_run_ids_that_look_like_the_mark_get_distinct_decodable_markers(
    tmp_path: Path,
) -> None:
    """Run ids `_mark.json`, `_x` and `%5Fmark.json` are marked apart from the mark and all reported."""
    store = _preallocated(tmp_path)
    ids = ["_mark.json", "_x", "%5Fmark.json"]
    for run_id in ids:
        write_intact_run(store, label="p", run_id=run_id, status="started")
    manager = ChunkManager(
        binding=make_test_binding(tmp_path, product=store.name, label="p"), workspace=tmp_path
    )

    unfinished = manager.unfinished_runs(product="p").runs
    manager.close()

    assert json.loads((store / MARK).read_text()) == {"schema_version": "v2"}
    assert len(_markers(store)) == 3, _markers(store)
    assert sorted(run_id_of_active_marker(name) for name in _markers(store)) == sorted(ids)
    assert sorted(run.run_id for run in unfinished) == sorted(ids)


def test_symptom_s7_another_writers_question_reports_a_resume_that_continues_a_failed_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While `resume_existing` continues a run recorded as failed, the run is unfinished.

    The ingest asks nothing itself. When the resumed run publishes its first non-terminal
    `run.json`, the marker `redo` must already exist, and a second manager asks the question
    right after that publication. This row passes on the code before the marker prefix holds
    the mark: it is a characterisation row that keeps the behaviour in place.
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
    publish = FsspecAtomicWriter.replace_atomic

    def ask_after_first_publication(self: Any, uri: Any, data: bytes, *a: Any, **k: Any) -> Any:
        first = uri.path.endswith("/runs/redo/run.json") and not asked
        first = first and json.loads(data)["status"] == "started"
        if first:
            marker_first.append("redo" in _markers(store))
        out = publish(self, uri, data, *a, **k)
        if first:
            other = ChunkManager(binding=binding, workspace=tmp_path / "ws-other")
            asked.append([run.run_id for run in other.unfinished_runs(product="p").runs])
            other.close()
        return out

    monkeypatch.setattr(FsspecAtomicWriter, "replace_atomic", ask_after_first_publication)
    # A retried pod reuses its run id; the CLI offers no flag for it, so the id is fixed here.
    monkeypatch.setattr("firecube.cli.main.ensure_run_id", lambda **_: "redo")
    args = _ingest_args(store)[:-4]  # without the slot range, so the run id stays as fixed
    result = CliRunner().invoke(cli, [*args, "--option", "resume_existing=true"])

    assert result.exit_code == 0, result.output
    assert marker_first == [True], "the marker must exist before the first non-terminal run.json"
    assert asked == [["redo"]], "the continued run must be reported while it runs"
    assert "redo" not in _markers(store)
