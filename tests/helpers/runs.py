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

"""Shared builder for run directories under ``.firecube/runs/``.

``write_intact_run`` records a run through the control plane, so its ``run.json`` and
event segments are the bytes a writer leaves. ``damage_run`` then breaks that directory
in one of the ways named in ``DAMAGE_CASES``. A test that needs a run record, intact or
damaged, builds it here and does not hand-roll ``run.json``.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Literal

from firecube.core.controlplane import ChunkManager
from tests.helpers.storage import make_test_binding

DamageCase = Literal[
    "run_json_missing_with_segments",
    "run_json_not_json_with_segments",
    "run_json_not_json_no_segments",
    "run_json_zero_bytes_no_segments",
    "run_json_is_a_list",
    "run_json_field_wrong_type",
    "run_json_status_missing",
    "run_json_status_unknown",
    "segment_garbage_line",
]

DAMAGE_CASES: tuple[DamageCase, ...] = (
    "run_json_missing_with_segments",
    "run_json_not_json_with_segments",
    "run_json_not_json_no_segments",
    "run_json_zero_bytes_no_segments",
    "run_json_is_a_list",
    "run_json_field_wrong_type",
    "run_json_status_missing",
    "run_json_status_unknown",
    "segment_garbage_line",
)

# Damage that reads only run.json: the commands that never open a segment judge these.
RUN_JSON_DAMAGE_CASES: tuple[DamageCase, ...] = tuple(
    case for case in DAMAGE_CASES if case != "segment_garbage_line"
)

# A zero-byte run.json with no segments counts as a write in progress for a short time;
# an mtime this old puts the file past any such bound.
_LONG_AGO_S = 7 * 24 * 3600


def run_dir_of(store: Path, run_id: str) -> Path:
    """The directory of run ``run_id`` in the local store at ``store``."""
    return store / ".firecube" / "runs" / run_id


def write_intact_run(
    store: Path,
    *,
    label: str,
    run_id: str,
    status: Literal["started", "complete"] = "complete",
) -> Path:
    """Record run ``run_id`` in ``store`` through the control plane; return its directory."""
    manager = ChunkManager(
        binding=make_test_binding(store.parent, product=store.name, label=label),
        workspace=store.parent / "run-builder-workspace",
    )
    try:
        record = {
            "product": label,
            "run_id": run_id,
            "output_path": str(store),
            "output_format": "zarr",
            "size": 0,
        }
        manager.record_run_started(**record, meta={"plugin": "run-builder"})
        if status == "complete":
            manager.record_run_terminal(**record, meta={"plugin": "run-builder"}, status="complete")
    finally:
        manager.close()
    return run_dir_of(store, run_id)


def _segments(run_dir: Path) -> list[Path]:
    return sorted(run_dir.glob("events-*.jsonl"))


def damage_run(run_dir: Path, case: str) -> None:
    """Break the intact run in ``run_dir`` in the way ``case`` names."""
    run_json = run_dir / "run.json"
    if case == "run_json_missing_with_segments":
        run_json.unlink()
    elif case == "run_json_not_json_with_segments":
        run_json.write_text("{not json", encoding="utf-8")
    elif case == "run_json_not_json_no_segments":
        run_json.write_text("{not json", encoding="utf-8")
        for segment in _segments(run_dir):
            segment.unlink()
    elif case == "run_json_zero_bytes_no_segments":
        run_json.write_bytes(b"")
        os.utime(
            run_json,
            (run_json.stat().st_atime - _LONG_AGO_S, run_json.stat().st_mtime - _LONG_AGO_S),
        )
        for segment in _segments(run_dir):
            segment.unlink()
    elif case == "run_json_is_a_list":
        run_json.write_text("[1, 2, 3]", encoding="utf-8")
    elif case == "run_json_field_wrong_type":
        record = json.loads(run_json.read_text(encoding="utf-8"))
        record["updated_at"] = "yesterday"
        record["parts"] = "two"
        run_json.write_text(json.dumps(record), encoding="utf-8")
    elif case == "run_json_status_missing":
        record = json.loads(run_json.read_text(encoding="utf-8"))
        del record["status"]
        run_json.write_text(json.dumps(record), encoding="utf-8")
    elif case == "run_json_status_unknown":
        record = json.loads(run_json.read_text(encoding="utf-8"))
        record["status"] = "paused"
        run_json.write_text(json.dumps(record), encoding="utf-8")
    elif case == "segment_garbage_line":
        with _segments(run_dir)[-1].open("a", encoding="utf-8") as handle:
            handle.write("this line is not an event\n")
    else:
        raise ValueError(f"unknown damage case: {case}")


def _shifted(document: object, seconds: float, keys: tuple[str, ...]) -> object:
    if isinstance(document, dict):
        for key in keys:
            if isinstance(document.get(key), int | float):
                document[key] -= seconds
    return document


def age_run(run_dir: Path, seconds: float) -> None:
    """Make the run in ``run_dir`` look ``seconds`` older, as far as its damage lets it.

    Shifts the mtime of every file, the timestamps ``run.json`` holds and the timestamps of
    every readable segment line, so a reader that judges age from any of them sees an old run.
    A field or line that is not readable is left alone.
    """
    run_json = run_dir / "run.json"
    if run_json.is_file():
        try:
            record = json.loads(run_json.read_text(encoding="utf-8"))
        except ValueError:
            record = None
        if isinstance(record, dict):
            _shifted(record, seconds, ("started_at", "updated_at", "completed_at"))
            run_json.write_text(json.dumps(record), encoding="utf-8")
    for segment in _segments(run_dir):
        lines = []
        for line in segment.read_text(encoding="utf-8").splitlines():
            try:
                event = json.loads(line)
            except ValueError:
                lines.append(line)
                continue
            _shifted(event, seconds, ("timestamp",))
            if isinstance(event, dict):
                _shifted(event.get("record"), seconds, ("timestamp",))
            lines.append(json.dumps(event))
        segment.write_text("\n".join(lines) + "\n", encoding="utf-8")
    for path in [run_dir, *run_dir.iterdir()]:
        stat = path.stat()
        os.utime(path, (stat.st_atime - seconds, stat.st_mtime - seconds))


def unmark_store(store: Path) -> None:
    """Remove the store mark and the run markers, so a writer on it runs the full scan."""
    shutil.rmtree(store / ".firecube" / "active", ignore_errors=True)
    (store / ".firecube" / "active.json").unlink(missing_ok=True)


def write_damaged_run(store: Path, *, label: str, run_id: str, case: str, age_s: float = 0) -> Path:
    """Build an intact complete run in ``store``, damage it as ``case`` says, return its directory.

    With ``age_s`` the damaged run is then aged by that many seconds (see ``age_run``).
    """
    run_dir = write_intact_run(store, label=label, run_id=run_id)
    damage_run(run_dir, case)
    unmark_store(store)  # a run damaged behind the markers' back is found by the full scan only
    if age_s:
        age_run(run_dir, age_s)
    return run_dir
