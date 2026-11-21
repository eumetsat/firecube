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
import re
from pathlib import Path

import pytest
from click.testing import CliRunner, Result

from firecube.cli.main import cli
from tests.helpers.runs import (
    DAMAGE_CASES,
    RUN_JSON_DAMAGE_CASES,
    damage_run,
    run_dir_of,
    write_damaged_run,
    write_intact_run,
)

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


def _cube_with_damaged_run(root: Path, case: str, *, age_s: float = 0) -> Path:
    """Ingest a cube, then add one completed run and damage it as ``case`` says."""
    first = _ingest(root)
    assert first.exit_code == 0, first.output
    store = root / "t.zarr"
    write_damaged_run(store, label=LABEL, run_id=RUN_ID, case=case, age_s=age_s)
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


@BY_CASE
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


@BY_CASE
def test_ingest_refuses_a_damaged_run_and_names_it(tmp_path: Path, case: str) -> None:
    """Every row except run_json_zero_bytes_no_segments and run_json_field_wrong_type passes
    before the classifier and is a characterisation."""
    store = _cube_with_damaged_run(tmp_path, case)
    before = sorted(p.name for p in (store / ".firecube" / "runs").iterdir())

    result = _ingest(tmp_path, "--option", "resume_existing=true")

    _assert_refused_naming_the_run(result)
    assert sorted(p.name for p in (store / ".firecube" / "runs").iterdir()) == before, (
        "the refused ingest recorded a run"
    )


def test_ingest_refuses_a_started_run_damaged_in_place_behind_its_marker(tmp_path: Path) -> None:
    assert _ingest(tmp_path).exit_code == 0
    store = tmp_path / "t.zarr"
    run_dir = write_intact_run(store, label=LABEL, run_id=RUN_ID, status="started")
    damage_run(run_dir, "run_json_not_json_with_segments")
    assert (store / ".firecube" / "active" / RUN_ID).exists(), "the run has no marker"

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
    write_damaged_run(store, label=LABEL, run_id=RUN_ID, case=case)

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
