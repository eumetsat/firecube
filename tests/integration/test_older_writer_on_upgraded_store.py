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

"""A v0.1.8 writer is refused by a store that the tree under test has written to.

``tests/integration/test_run_record_backward_compat.py`` uses an older writer to build cubes
that the tree under test then reads. The boundary here is the reverse: an older writer run on
a store that the tree under test has written to. A v0.1.8 process needs its own interpreter,
so this module drives ``git archive v0.1.8`` through ``tests/helpers/older_release.py``.

The store is preallocated by v0.1.8, then the tree under test ingests one slot range into it
and finishes that run. v0.1.8 refuses a run event whose ``schema_version`` is not ``"v2"``, so
the refusal depends on the tree under test writing a newer event schema. The refusal rows
fail until it does.

One row is a characterisation test of a gap that is accepted behaviour: it passes on the
tree captured at 36b4e660 and must keep passing. ``force_reingest`` with a slot range reads
no run before its first write, so v0.1.8 writes a run and a chunk before it fails.

The gap of a store whose runs from the tree under test are all failed is closed: the upgrade
records the fence run ``ledger-upgrade``, which v0.1.8 reads whatever the other runs say, and
its v3 event is refused. The fenced row fails until it does.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from tests.helpers.older_release import current_tree, release_tree, run_cli

pytestmark = [pytest.mark.integration, pytest.mark.slow]

PLUGIN = "direct_zarr_capable_test_plugin"
STORAGE_FLAGS = ["--storage-type", "local", "--storage-driver", "fsspec"]
APPEND_SLOTS = ["--slot-start", "100", "--slot-end", "200"]
OLD_TREE_REFUSAL = "Unsupported event schema version"

# mode id: (--option arguments, slot arguments)
MODES = {
    "plain": ([], APPEND_SLOTS),
    "resume_existing": (["resume_existing=true"], APPEND_SLOTS),
    "force_reingest_without_slots": (["force_reingest=true"], []),
}


def _ingest(tree: Path, store: Path, options: list[str], slots: list[str]):
    argv = ["ingest", PLUGIN, "--input-data", "file:///tmp", "--option", "no_progress=true"]
    for option in options:
        argv += ["--option", option]
    argv += ["--target", store.as_uri(), "--product-name", "p", *slots]
    return run_cli(tree, *argv, *STORAGE_FLAGS, "--write-mode", "direct", timeout=180)


def _snapshot(store: Path) -> dict[str, tuple[int, int]]:
    """Map every file of the store to its mtime in nanoseconds and its size."""
    return {
        p.relative_to(store).as_posix(): (p.stat().st_mtime_ns, p.stat().st_size)
        for p in store.rglob("*")
        if p.is_file()
    }


@pytest.fixture(scope="module")
def upgraded_store(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A store preallocated by v0.1.8, then given one complete ingest run by the tree under test."""
    store = tmp_path_factory.mktemp("upgraded") / "cube.zarr"
    target = ["--target", store.as_uri(), "--product-name", "p", *STORAGE_FLAGS]
    old = run_cli(
        release_tree("v0.1.8"), "zarr", "preallocate", PLUGIN, *target, "--write-mode", "direct"
    )
    assert old.returncode == 0, old.stderr
    new = _ingest(current_tree(), store, [], ["--slot-start", "0", "--slot-end", "100"])
    assert new.returncode == 0, new.stderr
    return store


@pytest.mark.parametrize("mode", MODES)
def test_old_writer_is_refused_and_writes_nothing_on_upgraded_store(
    mode: str, upgraded_store: Path, tmp_path: Path
) -> None:
    """v0.1.8 stops on the tree under test's run before it creates or touches any file."""
    store = tmp_path / "cube.zarr"
    shutil.copytree(upgraded_store, store, copy_function=shutil.copy2)
    before = _snapshot(store)

    refused = _ingest(release_tree("v0.1.8"), store, *MODES[mode])

    assert refused.returncode != 0, f"v0.1.8 {mode} ingest was not refused:\n{refused.stdout}"
    assert OLD_TREE_REFUSAL in refused.stderr + refused.stdout
    assert _snapshot(store) == before


def test_old_writer_force_reingest_with_slots_writes_a_run_and_a_chunk_before_it_fails_p23fix_e3(
    upgraded_store: Path, tmp_path: Path
) -> None:
    """Characterisation of a known gap: the parallel-pod path is not fenced before its first write.

    While the tree under test writes event schema "v2", v0.1.8 reads its runs and the append
    succeeds. With any other schema v0.1.8 writes the run and the chunk, then fails on the
    schema and records its run failed.
    """
    store = tmp_path / "cube.zarr"
    shutil.copytree(upgraded_store, store, copy_function=shutil.copy2)
    before = _snapshot(store)
    first_segment = next((store / ".firecube" / "runs").glob("*slot=0-100/events-*.jsonl"))
    schema = json.loads(first_segment.read_text().splitlines()[0])["schema_version"]

    result = _ingest(release_tree("v0.1.8"), store, ["force_reingest=true"], APPEND_SLOTS)

    added = sorted(set(_snapshot(store)) - set(before))
    assert any(name.startswith(".firecube/runs/") and "slot=100-200" in name for name in added), (
        added
    )
    assert any(name.startswith("data/data/c/1/0") for name in added), added
    new_run = next((store / ".firecube" / "runs").glob("*slot=100-200/run.json"))
    status = json.loads(new_run.read_text())["status"]
    if schema == "v2":
        assert result.returncode == 0, result.stderr
        assert status == "complete"
    else:
        assert result.returncode != 0, f"schema {schema}: v0.1.8 did not fail:\n{result.stdout}"
        assert OLD_TREE_REFUSAL in result.stderr + result.stdout
        assert status == "failed"


@pytest.mark.parametrize("mode", ["plain", "resume_existing"])
def test_symptom_p23_older_writer_fenced_by_the_upgrade_even_when_the_new_runs_are_failed_p23fix_e3(
    mode: str, upgraded_store: Path, tmp_path: Path
) -> None:
    """v0.1.8 reads no failed run, so only the fence run of the upgrade can refuse it here."""
    store = tmp_path / "cube.zarr"
    shutil.copytree(upgraded_store, store, copy_function=shutil.copy2)
    new_runs = list((store / ".firecube" / "runs").glob("*slot=0-100/run.json"))
    assert len(new_runs) == 1
    record = json.loads(new_runs[0].read_text())
    record["status"] = "failed"
    new_runs[0].write_text(json.dumps(record, separators=(",", ":"), sort_keys=True))
    before = _snapshot(store)

    refused = _ingest(release_tree("v0.1.8"), store, *MODES[mode])

    assert refused.returncode != 0, f"v0.1.8 {mode} ingest was not refused:\n{refused.stdout}"
    assert OLD_TREE_REFUSAL in refused.stderr + refused.stdout
    assert _snapshot(store) == before
