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

"""A damaged run record is handled the same way by every command that meets it.

This is a new module because no existing one covers more than two of the seven commands.
Every case of ``tests.helpers.runs.DAMAGE_CASES`` is planted in a cube that a real ingest
wrote, and each command must exit 0 or 1 (never 70), name the run, and leave a way out:
``chunks runs abandon --run-id`` always works, and an ingest then succeeds. A damaged run
blocks every writer and is never swept by ``--all-stale``. Segment damage is judged only by
the commands that read segments (abandon and ingest); the others read ``run.json`` alone.

Some rows already behave correctly before the run-record classifier exists: they pass on the
code as it was before that work and are characterisations that keep the behaviour in place.
Each test that has such rows says which ones in its docstring.
"""

from __future__ import annotations

import json
import os
import re
import shlex
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner, Result

from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager, SpanCoverage
from tests.helpers.runs import (
    DAMAGE_CASES,
    RUN_JSON_DAMAGE_CASES,
    age_run,
    damage_run,
    run_dir_of,
    write_intact_run,
)
from tests.helpers.storage import make_test_binding

pytestmark = pytest.mark.integration

PLUGIN = "direct_zarr_capable_test_plugin"
LABEL = "direct_zarr_capable_test_product"
RUN_ID = "run-under-test"  # must not contain the word the assertions look for

BY_CASE = pytest.mark.parametrize("case", DAMAGE_CASES)
BY_RUN_JSON_CASE = pytest.mark.parametrize("case", RUN_JSON_DAMAGE_CASES)
# The cases that leave segments behind: abandoning such a run drops spans from the projection.
WITH_SEGMENTS = pytest.mark.parametrize(
    "case",
    [
        c
        for c in DAMAGE_CASES
        if c not in {"run_json_not_json_no_segments", "run_json_zero_bytes_no_segments"}
    ],
)


def _invoke(*args: str) -> Result:
    return CliRunner().invoke(cli, list(args))


def _ingest(root: Path, *extra: str) -> Result:
    return _invoke(
        "ingest",
        PLUGIN,
        "--input-data",
        root.as_uri(),
        "--write-mode",
        "direct",
        "--target",
        (root / "t.zarr").as_uri(),
        "--storage-type",
        "local",
        "--storage-driver",
        "fsspec",
        "--option",
        "no_progress=true",
        *extra,
    )


def _kill_writer(store: Path, run_id: str) -> None:
    """Make the writer of ``run_id`` look dead: its marker's heartbeat is an hour old."""
    for marker in (store / ".firecube" / "attempts").glob(f"{run_id}~*.json"):
        record = json.loads(marker.read_text(encoding="utf-8"))
        record["hb"] -= 3600
        marker.write_text(json.dumps(record), encoding="utf-8")


def _sweep(store: Path) -> Result:
    """Sweep the stale runs: the sweep is what removes the marker of an abandoned, dead writer."""
    return _invoke(
        "chunks", "runs", "abandon", "--target", store.as_uri(), "--all-stale",
        "--reason", "sweep", "--yes-i-really-mean-it",
    )  # fmt: skip


def _plant_damaged_run(store: Path, case: str, *, age_s: float = 0) -> Path:
    """Plant one run damaged as ``case`` says and return its directory.

    A run is complete when its ledger entry exists, whatever ``run.json`` says, so damage to
    ``run.json`` only matters for a run with no entry: a started run whose writer was killed
    (its marker stays, its heartbeat stale). A damaged segment is judged of a complete run.
    """
    if case == "segment_garbage_line":
        run_dir = write_intact_run(store, label=LABEL, run_id=RUN_ID)
    else:
        run_dir = write_intact_run(store, label=LABEL, run_id=RUN_ID, status="started")
        _kill_writer(store, RUN_ID)
    damage_run(run_dir, case)
    if age_s:
        age_run(run_dir, age_s)
    return run_dir


def _cube_with_damaged_run(root: Path, case: str, *, age_s: float = 0) -> Path:
    """Ingest a cube, then plant one damaged run as ``case`` says."""
    first = _ingest(root)
    assert first.exit_code == 0, first.output
    store = root / "t.zarr"
    _plant_damaged_run(store, case, age_s=age_s)
    return store


def _run_dir_state(store: Path) -> dict[str, bytes]:
    runs = store / ".firecube" / "runs"
    return {
        str(p.relative_to(runs)): p.read_bytes() for p in sorted(runs.rglob("*")) if p.is_file()
    }


def _assert_refused_naming_the_run(result: Result) -> None:
    assert result.exit_code == 1, (result.exit_code, result.output)
    assert RUN_ID in result.output, result.output


@BY_RUN_JSON_CASE
def test_runs_list_shows_a_damaged_run_as_damaged(tmp_path: Path, case: str) -> None:
    store = _cube_with_damaged_run(tmp_path, case)

    result = _invoke("chunks", "runs", "list", "--target", store.as_uri())

    assert result.exit_code == 0, (result.exit_code, result.output)
    (line,) = [row for row in result.output.splitlines() if row.startswith(RUN_ID)]
    assert "damaged" in line, line
    as_json = _invoke("chunks", "runs", "list", "--target", store.as_uri(), "-f", "json")
    assert as_json.exit_code == 0, as_json.output
    (row,) = [r for r in json.loads(as_json.stdout) if r["run_id"] == RUN_ID]
    assert row.get("reason") or row.get("error"), f"no damage reason in {row}"


@pytest.mark.parametrize("with_checkpoint", [False, True], ids=["no_checkpoint", "checkpoint"])
@pytest.mark.parametrize("run_json_bytes", [b"", b"{"], ids=["zero_bytes", "open_brace"])
def test_status_damaged_shows_the_damage_of_a_complete_run_record(
    tmp_path: Path, run_json_bytes: bytes, with_checkpoint: bool
) -> None:
    """The ledger entry keeps the run ``complete``. The default listing reads the summary of the
    run and lists it as complete with no damage line; ``--status damaged`` reads every
    ``run.json`` and shows the damage and its reason."""
    assert _ingest(tmp_path).exit_code == 0
    store = tmp_path / "t.zarr"
    run_dir = write_intact_run(store, label=LABEL, run_id=RUN_ID)
    assert list(run_dir.glob("events-*.jsonl")), "the planted run has no segments"
    if with_checkpoint:
        manager = ChunkManager(
            binding=make_test_binding(store.parent, product=store.name, label=LABEL),
            workspace=tmp_path / "checkpoint-workspace",
        )
        try:
            manager.write_checkpoint(LABEL)
        finally:
            manager.close()
    run_json = run_dir / "run.json"
    run_json.write_bytes(run_json_bytes)
    old = run_json.stat().st_mtime - 7 * 24 * 3600  # past any write-in-progress grace
    os.utime(run_json, (old, old))
    target = ("--target", store.as_uri())

    listed = _invoke("chunks", "runs", "list", *target, "-f", "json")

    assert listed.exit_code == 0, (listed.exit_code, listed.output)
    (row,) = [r for r in json.loads(listed.stdout) if r["run_id"] == RUN_ID]
    assert row["status"] == "complete", row
    assert not row["error"], f"the default JSON listing shows the damage of a complete run: {row}"
    table = _invoke("chunks", "runs", "list", *target).output.splitlines()
    assert any(line.startswith(RUN_ID) and "complete" in line for line in table), table
    assert not [line for line in table if line.strip().startswith("damaged:")], (
        f"the default listing shows the damage of a complete run: {table}"
    )
    only_damaged = _invoke("chunks", "runs", "list", *target, "--status", "damaged", "-f", "json")
    assert only_damaged.exit_code == 0, (only_damaged.exit_code, only_damaged.output)
    (damaged,) = json.loads(only_damaged.stdout)
    assert damaged["run_id"] == RUN_ID, damaged
    assert damaged["error"], f"--status damaged shows no reason for the damaged run.json: {damaged}"
    damaged_table = _invoke("chunks", "runs", "list", *target, "--status", "damaged").output
    lines = damaged_table.splitlines()
    (at,) = [i for i, line in enumerate(lines) if line.startswith(RUN_ID)]
    assert lines[at + 1].strip().startswith("damaged:"), damaged_table


def test_runs_list_from_the_checkpoint_prints_what_the_run_records_say(
    tmp_path: Path, subtests: Any
) -> None:
    """Runs in every state are recorded before and after a checkpoint. The table and the JSON of
    the listing hold, for each run, what its ``run.json`` holds."""
    assert _ingest(tmp_path).exit_code == 0
    store = tmp_path / "t.zarr"
    manager = ChunkManager(
        binding=make_test_binding(store.parent, product=store.name, label=LABEL),
        workspace=tmp_path / "records-workspace",
    )

    def record(run_id: str, end: str, *, slots: tuple[int, int], group: str, skipped: int) -> None:
        run = {
            "product": LABEL,
            "run_id": run_id,
            "output_path": str(store),
            "output_format": "zarr",
            "size": 0,
        }
        manager.record_run_started(**run, meta={"plugin": "p"}, slot_range=slots, slot_group=group)
        for part in range(2):  # two spans: a run with more than one part and more events
            manager.record_span(
                LABEL, run_id, f"{run_id}-{part}", group, "active",
                coverage=SpanCoverage(
                    group=group, arrays=[f"{group}/x"], time_index_ranges=[[part, part + 1]],
                    time_min="2024-01-01T00:00:00Z", time_max="2024-01-01T01:00:00Z",
                ),
                meta={"plugin": "p", "group": group},
            )  # fmt: skip
        if end in ("complete", "failed"):
            manager.record_run_terminal(
                **run, meta={"plugin": "p", "timestamps_skipped": skipped}, status=end,
                error="disk full" if end == "failed" else None, slot_range=slots, slot_group=group,
            )  # fmt: skip
        elif end == "abandoned":
            manager.abandon_run(product=LABEL, run_id=run_id, reason="operator stopped it")

    try:
        record("before-complete", "complete", slots=(0, 10), group="g0", skipped=3)
        record("before-failed", "failed", slots=(10, 20), group="g1", skipped=0)
        record("before-abandoned", "abandoned", slots=(20, 30), group="g2", skipped=0)
        manager.write_checkpoint(LABEL)  # refused while a run is started, so none is before it
        record("after-complete", "complete", slots=(40, 50), group="g4", skipped=7)
        record("after-failed", "failed", slots=(50, 60), group="g5", skipped=0)
        record("after-abandoned", "abandoned", slots=(60, 70), group="g6", skipped=0)
        record("after-started", "started", slots=(70, 80), group="g7", skipped=0)
    finally:
        manager.close()
    held = {
        path.parent.name: json.loads(path.read_text(encoding="utf-8"))
        for path in sorted((store / ".firecube" / "runs").glob("*/run.json"))
    }
    target = ("--target", store.as_uri())

    listed = _invoke("chunks", "runs", "list", *target, "-f", "json")

    assert listed.exit_code == 0, (listed.exit_code, listed.output)
    rows = {row["run_id"]: row for row in json.loads(listed.stdout)}
    assert set(rows) == set(held), sorted(set(rows) ^ set(held))
    for run_id, doc in held.items():
        with subtests.test(msg=f"json {run_id}"):
            if doc["status"] == "started":
                # The listing gives a started run the heartbeat of its attempt marker as updated_at.
                assert rows[run_id]["updated_at"] >= doc["started_at"], run_id
            expected = {
                "status": doc["status"],
                "started_at": doc["started_at"],
                **({} if doc["status"] == "started" else {"updated_at": doc["updated_at"]}),
                "completed_at": doc.get("completed_at"),
                "events": doc["events"],
                "parts": doc["parts"],
                "slot_range": doc.get("slot_range"),
                "slot_group": doc.get("slot_group"),
                "timestamps_skipped": doc.get("timestamps_skipped", 0),
                "error": doc.get("error"),
            }
            assert {key: rows[run_id][key] for key in expected} == expected, run_id
    table = _invoke("chunks", "runs", "list", *target).output.splitlines()
    printed = {line.split()[0]: line.split() for line in table[2:] if not line.startswith(" ")}
    assert set(printed) == set(held), sorted(set(printed) ^ set(held))
    for run_id, doc in held.items():
        with subtests.test(msg=f"table {run_id}"):
            _, status, state, parts, events, skipped, scope = printed[run_id]
            assert (status, parts, events, skipped) == (
                doc["status"], str(doc["parts"]), str(doc["events"]), str(doc.get("timestamps_skipped", 0))
            ), run_id  # fmt: skip
            assert state == "active", (run_id, state)
            if doc.get("slot_range") is None and doc.get("slot_group") is None:
                assert scope == "-", (run_id, scope)  # the run of the first ingest has no scope
            else:
                start, end = doc["slot_range"]
                assert scope == f"{doc['slot_group']}:[{start},{end})", (run_id, scope)
    assert not [line for line in table if line.strip().startswith("damaged:")], table


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            c,
            id=c,
            marks=pytest.mark.xfail(
                strict=True,
                reason=(
                    "plans/TODO.md: A damaged frozen segment of a complete run has no recovery "
                    "path. Remove this mark when the recovery of a damaged complete run is "
                    "decided and built."
                ),
            ),
        )
        if c == "segment_garbage_line"
        else c
        for c in DAMAGE_CASES
    ],
)
def test_abandon_by_id_recovers_a_damaged_run_and_ingest_then_succeeds(
    tmp_path: Path, case: str
) -> None:
    """Rows run_json_missing_with_segments, run_json_not_json_with_segments, run_json_status_missing
    and run_json_status_unknown pass before the classifier and are characterisations."""
    store = _cube_with_damaged_run(tmp_path, case)

    abandoned = _invoke(
        "chunks", "runs", "abandon", "--target", store.as_uri(), "--run-id", RUN_ID,
        "--reason", "damaged record", "--yes-i-really-mean-it",
    )  # fmt: skip

    assert abandoned.exit_code == 0, (abandoned.exit_code, abandoned.output)
    listed = _invoke("chunks", "runs", "list", "--target", store.as_uri(), "-f", "json")
    assert listed.exit_code == 0, listed.output
    states = {run["run_id"]: run["status"] for run in json.loads(listed.stdout)}
    assert states[RUN_ID] == "abandoned", states
    assert _sweep(store).exit_code == 0
    resumed = _ingest(tmp_path, "--option", "resume_existing=true")
    assert resumed.exit_code == 0, (resumed.exit_code, resumed.output)


@WITH_SEGMENTS
def test_abandon_by_id_of_a_damaged_completed_run_needs_confirmation_and_names_the_projection(
    tmp_path: Path, case: str
) -> None:
    store = _cube_with_damaged_run(tmp_path, case)
    before = _run_dir_state(store)

    refused = _invoke(
        "chunks", "runs", "abandon", "--target", store.as_uri(), "--run-id", RUN_ID,
        "--reason", "damaged record",
    )  # fmt: skip

    # A missing confirmation flag is a usage error (exit 2) everywhere in the CLI; never 70.
    assert refused.exit_code == 2, (refused.exit_code, refused.output)
    assert RUN_ID in refused.output, refused.output
    assert "--yes-i-really-mean-it" in refused.output, refused.output
    assert re.search(r"projection.*\b(leave|leaves|removed)\b|\b(leave|leaves|removed)\b.*projection", refused.output, re.I | re.S), refused.output  # fmt: skip
    assert "unchanged" not in refused.output.lower(), refused.output
    assert _run_dir_state(store) == before, "the refused abandon wrote to the run directory"


@BY_RUN_JSON_CASE
def test_abandon_all_stale_skips_a_damaged_run_and_names_it(tmp_path: Path, case: str) -> None:
    # Thirty days old, far past the one-hour stale threshold the run records: age alone
    # must not get a damaged run abandoned.
    store = _cube_with_damaged_run(tmp_path, case, age_s=30 * 24 * 3600)
    before = _run_dir_state(store)

    result = _invoke(
        "chunks", "runs", "abandon", "--target", store.as_uri(), "--all-stale",
        "--reason", "sweep", "--yes-i-really-mean-it",
    )  # fmt: skip

    assert result.exit_code == 0, (result.exit_code, result.output)
    assert RUN_ID in result.output and "damaged" in result.output.lower(), result.output
    assert _run_dir_state(store) == before, "the sweep changed a damaged run on the ground of age"


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=c) if c == "segment_garbage_line" else c for c in DAMAGE_CASES],
)
def test_ingest_refuses_a_damaged_run_and_names_it(tmp_path: Path, case: str) -> None:
    """Every row except run_json_zero_bytes_no_segments and run_json_field_wrong_type passes
    before the classifier and is a characterisation. The segment_garbage_line row runs with
    ``validate_zarr=true``. A plain DirectZarr resume reads which slots a complete run covers, so
    it is refused on that damage too; the ingests that validate the store or use slice keys were
    refused already."""
    store = _cube_with_damaged_run(tmp_path, case)
    before = sorted(p.name for p in (store / ".firecube" / "runs").iterdir())
    history = ("--option", "validate_zarr=true") if case == "segment_garbage_line" else ()

    result = _ingest(tmp_path, "--option", "resume_existing=true", *history)

    _assert_refused_naming_the_run(result)
    assert sorted(p.name for p in (store / ".firecube" / "runs").iterdir()) == before, (
        "the refused ingest recorded a run"
    )


def test_ingest_refuses_a_started_run_damaged_in_place_behind_its_marker(tmp_path: Path) -> None:
    assert _ingest(tmp_path).exit_code == 0
    store = tmp_path / "t.zarr"
    run_dir = write_intact_run(store, label=LABEL, run_id=RUN_ID, status="started")
    damage_run(run_dir, "run_json_not_json_with_segments")
    assert list((store / ".firecube" / "attempts").glob(f"{RUN_ID}~*.json")), (
        "the run has no marker"
    )

    _assert_refused_naming_the_run(_ingest(tmp_path, "--option", "resume_existing=true"))


@BY_RUN_JSON_CASE
def test_release_create_refuses_a_damaged_run_and_names_it(tmp_path: Path, case: str) -> None:
    """Every row except run_json_field_wrong_type passes before the classifier and is a
    characterisation."""
    store = _cube_with_damaged_run(tmp_path, case)
    artifact = tmp_path / "release.zip"

    result = _invoke(
        "release", "create", "1.0", "--output", artifact.as_uri(), "--target", store.as_uri(),
        "--yes-i-really-mean-it",
    )  # fmt: skip

    _assert_refused_naming_the_run(result)
    assert not artifact.exists(), "the refused release wrote its artifact"


@BY_RUN_JSON_CASE
def test_snapshot_restore_refuses_a_damaged_run_and_names_it(tmp_path: Path, case: str) -> None:
    first = _ingest(tmp_path)
    assert first.exit_code == 0, first.output
    store = tmp_path / "t.zarr"
    taken = _invoke("snapshot", "take", "--target", store.as_uri(), "-f", "json")
    assert taken.exit_code == 0, taken.output
    snapshot_id = json.loads(taken.stdout)["snapshot_id"]
    _plant_damaged_run(store, case)

    result = _invoke(
        "snapshot", "restore", snapshot_id, "--target", store.as_uri(), "--yes-i-really-mean-it"
    )

    _assert_refused_naming_the_run(result)


@BY_RUN_JSON_CASE
def test_metadata_list_names_a_damaged_revision_run_and_never_exits_70(
    tmp_path: Path, case: str
) -> None:
    """Rows run_json_missing_with_segments, run_json_not_json_with_segments,
    run_json_not_json_no_segments, run_json_is_a_list and run_json_zero_bytes_no_segments pass
    before the classifier and are characterisations."""
    first = _ingest(tmp_path)
    assert first.exit_code == 0, first.output
    store = tmp_path / "t.zarr"
    target = ("--target", store.as_uri())
    revised = _invoke("zarr", "metadata", "set", "title=Daily", *target, "--yes-i-really-mean-it")
    assert revised.exit_code == 0, revised.output
    (listed,) = json.loads(_invoke("zarr", "metadata", "list", "-f", "json", *target).stdout)
    revision_id = listed["run_id"]
    damage_run(run_dir_of(store, revision_id), case)

    result = _invoke("zarr", "metadata", "list", *target)

    # Either the listing refuses and names the run, or it lists the run in the damaged state.
    assert result.exit_code in (0, 1), (result.exit_code, result.output)
    assert revision_id in result.output, result.output
    assert result.exit_code == 1 or "damaged" in result.output, result.output


# --- the reader refuses, the listing and the hint tell the truth ---------------------------------

ABANDON_HINT = rf"chunks runs abandon .*--run-id {RUN_ID}\b"
RUN_JSON_EDITS: dict[str, Callable[[str], str]] = {
    "truncated": lambda text: text[: len(text) // 2],
    "a_json_list": lambda text: "[1, 2, 3]",
    "no_status": lambda text: json.dumps(
        {key: value for key, value in json.loads(text).items() if key != "status"}
    ),
    "updated_at_a_string": lambda text: json.dumps({**json.loads(text), "updated_at": "yesterday"}),
    "slot_range_of_one_slot": lambda text: json.dumps({**json.loads(text), "slot_range": [3]}),
}
SEGMENTED_RUN_JSON_CASES = [
    case for case in RUN_JSON_DAMAGE_CASES if not case.endswith("no_segments")
]
BY_RUN_JSON_EDIT = pytest.mark.parametrize("edit", RUN_JSON_EDITS.values(), ids=RUN_JSON_EDITS)


def _assert_refused_naming_the_abandon_command(result: Result) -> None:
    _assert_refused_naming_the_run(result)
    assert re.search(ABANDON_HINT, result.output), f"no abandon command in: {result.output}"


def _cube_with_run_json_edited(root: Path, edit: Callable[[str], str]) -> Path:
    """Ingest a cube, add a started run whose writer died, rewrite its ``run.json`` through ``edit``."""
    assert _ingest(root).exit_code == 0
    store = root / "t.zarr"
    run_json = write_intact_run(store, label=LABEL, run_id=RUN_ID, status="started") / "run.json"
    run_json.write_text(edit(run_json.read_text(encoding="utf-8")), encoding="utf-8")
    _kill_writer(store, RUN_ID)
    return store


def _printed_abandon_command(output: str) -> list[str]:
    """The arguments of the first ``firecube chunks runs abandon`` line in ``output``."""
    lines = re.findall(r"^\s*firecube (chunks runs abandon .*)$", output, re.M)
    assert lines, f"no abandon command in: {output}"
    return ["recovered" if arg == "<reason>" else arg for arg in shlex.split(lines[0])]


READERS: dict[str, Callable[[Path, Path], Result]] = {
    "current_listing": lambda root, store: _invoke("chunks", "list", "--target", store.as_uri()),
    "history_listing": lambda root, store: _invoke(
        "chunks", "list", "--include-replaced", "--target", store.as_uri()
    ),
    "compact_rebuild": lambda root, store: _invoke(
        "chunks", "compact", "rebuild", "--target", store.as_uri()
    ),
    "append_ingest": lambda root, store: _ingest(root, "--option", "resume_existing=true"),
}


@pytest.mark.parametrize("reader", READERS)
@BY_RUN_JSON_EDIT
def test_a_reader_refuses_a_completed_run_with_a_damaged_run_json(
    tmp_path: Path, edit: Callable[[str], str], reader: str
) -> None:
    """A run with no ledger entry and a damaged ``run.json`` is refused, with the abandon command,
    by every reader that meets it. The current listing never meets it: it folds the ledger. A
    damaged ``run.json`` is informational, so it no longer hides a completed run:
    ``chunks list`` still lists the spans of the run the first ingest completed."""
    if reader == "current_listing":
        assert _ingest(tmp_path).exit_code == 0
        store = tmp_path / "t.zarr"
        target = ("--target", store.as_uri(), "-f", "json")
        before = {row["key"] for row in json.loads(_invoke("chunks", "list", *target).stdout)}
        assert before, "the completed run planted no span"
        (run_json,) = (store / ".firecube" / "runs").glob("*/run.json")
        run_json.write_text(edit(run_json.read_text(encoding="utf-8")), encoding="utf-8")

        result = _invoke("chunks", "list", *target)

        assert result.exit_code == 0, (result.exit_code, result.output)
        assert {row["key"] for row in json.loads(result.stdout)} == before
        return
    store = _cube_with_run_json_edited(tmp_path, edit)

    result = READERS[reader](tmp_path, store)

    _assert_refused_naming_the_abandon_command(result)


@pytest.mark.parametrize("damage", ["garbage_line", "torn_tail"])
@pytest.mark.parametrize(
    "command",
    [
        "chunks_list",
        "compact_rebuild",
        "append_ingest_validate_zarr",
        "append_ingest_force_reingest",
    ],
)
def test_a_damaged_segment_of_a_complete_run_is_refused_with_the_abandon_command(
    tmp_path: Path, damage: str, command: str
) -> None:
    store = _cube_with_damaged_run(tmp_path, "segment_garbage_line")
    if damage == "torn_tail":  # replace the garbage line with a last line cut short
        segment = sorted(run_dir_of(store, RUN_ID).glob("events-*.jsonl"))[-1]
        intact = segment.read_text(encoding="utf-8").replace("this line is not an event\n", "")
        segment.write_bytes(intact.encode()[:-12])
    target = ("--target", store.as_uri())
    result = {
        "chunks_list": lambda: _invoke("chunks", "list", *target),
        "compact_rebuild": lambda: _invoke("chunks", "compact", "rebuild", *target),
        "append_ingest_validate_zarr": lambda: _ingest(
            tmp_path, "--option", "resume_existing=true", "--option", "validate_zarr=true"
        ),
        "append_ingest_force_reingest": lambda: _ingest(
            tmp_path, "--option", "force_reingest=true"
        ),
    }[command]()

    _assert_refused_naming_the_abandon_command(result)


def test_plain_append_refuses_a_damaged_segment_of_a_complete_run_and_leaves_the_payload(
    tmp_path: Path,
) -> None:
    """A DirectZarr ``resume_existing`` append skips a slot that an active span of a complete run
    covers, so it reads which slots the complete runs cover. A damaged event segment of a complete
    run makes that coverage unjudgeable, and treating it as empty would let the append overwrite
    completed data. The append is therefore refused, naming the abandon command, like the other
    ingests that read history (see test_a_damaged_segment_of_a_complete_run_is_refused_with_the_abandon_command).
    The refused run is not recorded as complete and no payload file changes."""
    store = _cube_with_damaged_run(tmp_path, "segment_garbage_line")
    runs_dir = store / ".firecube" / "runs"
    before_runs = {p.name for p in runs_dir.iterdir()}
    payload = {
        p: p.read_bytes()
        for p in sorted(store.rglob("*"))
        if p.is_file() and ".firecube" not in p.relative_to(store).parts
    }

    result = _ingest(tmp_path, "--option", "resume_existing=true")

    _assert_refused_naming_the_abandon_command(result)
    (new_run,) = {p.name for p in runs_dir.iterdir()} - before_runs
    recorded = json.loads((runs_dir / new_run / "run.json").read_text(encoding="utf-8"))
    assert recorded["status"] == "failed", (new_run, recorded["status"])
    after = {
        p: p.read_bytes()
        for p in sorted(store.rglob("*"))
        if p.is_file() and ".firecube" not in p.relative_to(store).parts
    }
    assert after == payload, "the refused append changed the payload"


def test_resume_refuses_a_damaged_tail_segment_beyond_the_checkpoint_and_leaves_the_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A resume asks for the slots of its own range only, yet a damaged segment of a run recorded
    after the checkpoint is refused even when that run's slots lie outside the range."""
    from firecube.ingestor.registry.loader import discover_ingestors

    store = tmp_path / "t.zarr"
    runs_dir = store / ".firecube" / "runs"
    plugin = discover_ingestors()[PLUGIN]

    def ingest_slots(slots: list[int], *extra: str) -> Result:
        monkeypatch.setattr(plugin, "discover_source_files", lambda self, ctx: slots)
        return _ingest(tmp_path, *extra)

    assert ingest_slots([0]).exit_code == 0
    manager = ChunkManager(
        binding=make_test_binding(store.parent, product=store.name, label=LABEL),
        workspace=tmp_path / "checkpoint-workspace",
    )
    try:
        manager.write_checkpoint(LABEL)
    finally:
        manager.close()
    before_tail = set(runs_dir.iterdir())
    assert ingest_slots([100, 101], "--option", "resume_existing=true").exit_code == 0
    (tail_run,) = set(runs_dir.iterdir()) - before_tail
    segment = sorted(tail_run.glob("events-*.jsonl"))[-1]
    with segment.open("a", encoding="utf-8") as handle:
        handle.write("this line is not an event\n")
    payload = {
        p: p.read_bytes()
        for p in sorted(store.rglob("*"))
        if p.is_file() and ".firecube" not in p.relative_to(store).parts
    }

    result = ingest_slots([10], "--option", "resume_existing=true")

    assert result.exit_code == 1, (result.exit_code, result.output)
    assert "ControlPlaneCorruptionError" in result.output, result.output
    assert "chunks runs abandon" in result.output, result.output
    after = {
        p: p.read_bytes()
        for p in sorted(store.rglob("*"))
        if p.is_file() and ".firecube" not in p.relative_to(store).parts
    }
    assert after == payload, "the refused resume changed the payload"


@pytest.mark.parametrize(
    "void_kind", ["second_terminal_entry", "completion_past_the_ledger_window"]
)
def test_ranged_coverage_ignores_a_void_tail_entry_that_names_a_damaged_segment(
    tmp_path: Path, void_kind: str
) -> None:
    """A ledger entry after the checkpoint that never took effect (a second terminal entry of an
    attempt, or a completion created more than the ledger window after its ``seen``) adds no
    span, so its segments are not read. The ranged question answers as the whole-product
    question does on the same store."""
    product = "store.zarr"

    def completed_run(manager: ChunkManager, run_id: str, first: int) -> None:
        run = {
            "product": product,
            "run_id": run_id,
            "output_path": "file:///tmp/x",
            "output_format": "zarr",
            "size": 1,
            "meta": {"plugin": "t"},
        }
        manager.record_run_started(**run)
        manager.record_span(
            product, run_id, "b", "g", "active",
            coverage=SpanCoverage(
                group="g", arrays=["g/v"], time_index_ranges=[[first, first + 9]],
                time_min="2024-01-01T00:00:00", time_max="2024-01-02T00:00:00",
            ),
            meta={"plugin": "t", "group": "g"},
        )  # fmt: skip
        manager.record_run_terminal(**run, status="complete")

    binding = make_test_binding(tmp_path, product=product)
    manager = ChunkManager(binding=binding, workspace=tmp_path)
    try:
        for index in range(10):
            completed_run(manager, f"r{index}", index * 10)
        manager.write_checkpoint(product)
        completed_run(manager, "r10", 100)
    finally:
        manager.close()
    ledger = tmp_path / product / ".firecube" / "ledger"
    last = sorted(ledger.glob("*/*.json"))[-1]
    entry = json.loads(last.read_text(encoding="utf-8"))
    void = {**entry, "n": entry["n"] + 1, "op": "void-terminal-entry"}
    if void_kind == "completion_past_the_ledger_window":
        void.update(attempt="f" * 32, seen=void["n"] - 1001)
    segment = f"events-{void['attempt']}-99999.jsonl"
    void["run"] = {**void["run"], "segments": [segment], "segment_digests": {}}
    run_dir = tmp_path / product / ".firecube" / "runs" / entry["run_id"]
    (run_dir / segment).write_bytes(b"not-json\n")
    (last.parent / f"{void['n']:020d}.json").write_text(json.dumps(void), encoding="utf-8")
    manager = ChunkManager(binding=binding, workspace=tmp_path)
    try:
        whole = manager.slot_coverage(product=product, group="g")

        ranged = manager.slot_coverage(product=product, group="g", slot_range=(100, 110))

        assert whole == {"g": ((0, 110),)}
        assert ranged == {"g": ((100, 110),)}
    finally:
        manager.close()


@pytest.mark.parametrize("recorded_run_id", ["other-run", None])
def test_a_started_run_that_records_another_run_id_is_damaged_under_its_directory(
    tmp_path: Path, recorded_run_id: str | None
) -> None:
    assert _ingest(tmp_path).exit_code == 0
    store = tmp_path / "t.zarr"
    run_dir = write_intact_run(store, label=LABEL, run_id="victim-run", status="started")
    record = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    (run_dir / "run.json").write_text(
        json.dumps({**record, "run_id": recorded_run_id}), encoding="utf-8"
    )
    _kill_writer(store, "victim-run")
    target = ("--target", store.as_uri())

    listed = json.loads(_invoke("chunks", "runs", "list", *target, "-f", "json").stdout)

    states = {run["run_id"]: run["status"] for run in listed}
    assert states.get("victim-run") == "damaged", states
    refused = _invoke(
        "release", "create", "1.0", "--output", (tmp_path / "r.zip").as_uri(), *target,
        "--yes-i-really-mean-it",
    )  # fmt: skip
    assert refused.exit_code == 1, refused.output
    recovered = _invoke(*_printed_abandon_command(refused.output))
    assert recovered.exit_code == 0, (recovered.exit_code, recovered.output)
    assert _sweep(store).exit_code == 0
    assert _ingest(tmp_path, "--option", "resume_existing=true").exit_code == 0


def _plant_a_stray_jsonl_file(store: Path) -> str:
    (store / ".firecube" / "runs" / "legacy.jsonl").write_text("{}\n", encoding="utf-8")
    return "legacy.jsonl"


def _plant_a_run_json_directory(store: Path) -> str:
    # A run with no ledger entry: the entry, not run.json, says a run completed.
    run_json = write_intact_run(store, label=LABEL, run_id=RUN_ID, status="started") / "run.json"
    _kill_writer(store, RUN_ID)
    run_json.unlink()
    run_json.mkdir()
    return RUN_ID


@pytest.mark.parametrize(
    ("plant", "blocks_writers"),
    [(_plant_a_stray_jsonl_file, False), (_plant_a_run_json_directory, True)],
    ids=["_plant_a_stray_jsonl_file", "_plant_a_run_json_directory"],
)
def test_abandon_by_id_clears_a_run_entry_that_is_not_a_run_directory(
    tmp_path: Path, plant: Callable[[Path], str], blocks_writers: bool
) -> None:
    """A stray file under ``runs/`` has no marker and no ledger entry, so no writer meets it:
    only the listing, which scans ``runs/``, reports it."""
    assert _ingest(tmp_path).exit_code == 0
    store = tmp_path / "t.zarr"
    entry = plant(store)
    listed = _invoke("chunks", "runs", "list", "--target", store.as_uri())
    assert any(row.startswith(entry) and "damaged" in row for row in listed.output.splitlines())
    if blocks_writers:
        assert _ingest(tmp_path, "--option", "resume_existing=true").exit_code == 1

    abandoned = _invoke(
        "chunks", "runs", "abandon", "--target", store.as_uri(), "--run-id", entry,
        "--reason", "damaged entry", "--yes-i-really-mean-it",
    )  # fmt: skip

    assert abandoned.exit_code == 0, (abandoned.exit_code, abandoned.output)
    listed = _invoke("chunks", "runs", "list", "--target", store.as_uri(), "-f", "json")
    states = {run["run_id"]: run["status"] for run in json.loads(listed.stdout)}
    assert states[entry] == "abandoned", states
    assert _sweep(store).exit_code == 0
    resumed = _ingest(tmp_path, "--option", "resume_existing=true")
    assert resumed.exit_code == 0, (resumed.exit_code, resumed.output)


@BY_RUN_JSON_CASE
def test_a_damaged_run_is_never_listed_active_and_rebuild_names_the_abandon_command(
    tmp_path: Path, case: str
) -> None:
    store = _cube_with_damaged_run(tmp_path, case)

    listed = _invoke("chunks", "runs", "list", "--target", store.as_uri())

    assert listed.exit_code == 0, listed.output
    (row,) = [line for line in listed.output.splitlines() if line.startswith(RUN_ID)]
    assert "damaged" in row and "active" not in row.split(), row
    _assert_refused_naming_the_abandon_command(
        _invoke("chunks", "compact", "rebuild", "--target", store.as_uri())
    )


def test_a_run_record_with_an_integer_above_the_float_range_is_damaged_and_recoverable(
    tmp_path: Path,
) -> None:
    assert _ingest(tmp_path).exit_code == 0
    store = tmp_path / "t.zarr"
    run_json = write_intact_run(store, label=LABEL, run_id=RUN_ID, status="started") / "run.json"
    record = json.loads(run_json.read_text(encoding="utf-8"))
    run_json.write_text(json.dumps({**record, "updated_at": 0, "events": 10**400}), "utf-8")
    _kill_writer(store, RUN_ID)
    before = _run_dir_state(store)
    target = ("--target", store.as_uri())

    listed = _invoke("chunks", "runs", "list", *target)

    assert listed.exit_code == 0, (listed.exit_code, listed.output)
    (row,) = [line for line in listed.output.splitlines() if line.startswith(RUN_ID)]
    assert "damaged" in row, row
    swept = _invoke(
        "chunks", "runs", "abandon", *target, "--all-stale", "--reason", "sweep",
        "--yes-i-really-mean-it",
    )  # fmt: skip
    assert swept.exit_code == 0, (swept.exit_code, swept.output)
    assert RUN_ID in swept.output and "damaged" in swept.output.lower(), swept.output
    assert _run_dir_state(store) == before, "the sweep changed a damaged run"
    abandoned = _invoke(
        "chunks", "runs", "abandon", *target, "--run-id", RUN_ID, "--reason", "huge count",
        "--yes-i-really-mean-it",
    )  # fmt: skip
    assert abandoned.exit_code == 0, (abandoned.exit_code, abandoned.output)
    assert _sweep(store).exit_code == 0
    resumed = _ingest(tmp_path, "--option", "resume_existing=true")
    assert resumed.exit_code == 0, (resumed.exit_code, resumed.output)


@BY_RUN_JSON_CASE
def test_a_refusal_prints_an_abandon_command_that_carries_the_confirmation(
    tmp_path: Path, case: str
) -> None:
    """A run with no segments needs no confirmation: the two ``*_no_segments`` rows pass before the
    hint carries the flag and keep a command that does not ask for more than it needs."""
    store = _cube_with_damaged_run(tmp_path, case)

    refused = _invoke(
        "release", "create", "1.0", "--output", (tmp_path / "r.zip").as_uri(),
        "--target", store.as_uri(), "--yes-i-really-mean-it",
    )  # fmt: skip

    assert refused.exit_code == 1, refused.output
    command = _printed_abandon_command(refused.output)
    assert ("--yes-i-really-mean-it" in command) == (not case.endswith("no_segments")), command


@pytest.mark.parametrize("case", SEGMENTED_RUN_JSON_CASES)
def test_abandon_dry_run_of_a_damaged_run_with_segments_says_its_spans_leave(
    tmp_path: Path, case: str
) -> None:
    store = _cube_with_damaged_run(tmp_path, case)
    before = _run_dir_state(store)

    result = _invoke(
        "chunks", "runs", "abandon", "--target", store.as_uri(), "--run-id", RUN_ID,
        "--reason", "preview", "--dry-run",
    )  # fmt: skip

    assert result.exit_code == 0, (result.exit_code, result.output)
    assert re.search(r"projection.*\b(leave|leaves)\b|\b(leave|leaves)\b.*projection", result.output, re.I | re.S), result.output  # fmt: skip
    assert _run_dir_state(store) == before, "the dry run wrote to the run directory"
