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

from __future__ import annotations

import logging
import os
import time
from pathlib import Path

import pytest

from firecube.core.controlplane._wal_reader import WalReader
from firecube.core.filesystem import FsspecFilesystem
from firecube.core.storage.uri import StorageUri
from tests.helpers.storage import make_test_binding

pytestmark = pytest.mark.unit


def _reader(tmp_root: Path, product: str = "product.zarr") -> WalReader:
    binding = make_test_binding(tmp_root, product=product)
    return WalReader(
        fs=FsspecFilesystem(binding),
        resolver=lambda _product: (binding.identity.product_uri, binding.identity.product_uri),
        log=logging.getLogger(__name__),
        run_stale_threshold_s=3600,
    )


def _run_dir(tmp_root: Path, product: str, run_id: str) -> Path:
    return tmp_root / product / ".firecube" / "runs" / run_id


def test_read_run_entry_missing_dir_returns_none(tmp_path: Path) -> None:
    tmp_root = tmp_path
    reader = _reader(tmp_root)
    run_dir = StorageUri.from_local_path(_run_dir(tmp_root, "product.zarr", "missing"))

    entry = reader.read_run_entry(
        product="product.zarr",
        run_dir=run_dir,
        run_uri=run_dir.to_str(),
        run_id="missing",
    )

    assert entry is None


def test_read_run_entry_missing_meta_with_segments_is_damaged(tmp_path: Path) -> None:
    tmp_root = tmp_path
    reader = _reader(tmp_root)
    run_dir_path = _run_dir(tmp_root, "product.zarr", "orphan")
    run_dir_path.mkdir(parents=True)
    (run_dir_path / "events-0001.jsonl").write_text('{"event_type": "noop"}\n', encoding="utf-8")
    run_dir = StorageUri.from_local_path(run_dir_path)

    entry = reader.read_run_entry(
        product="product.zarr",
        run_dir=run_dir,
        run_uri=run_dir.to_str(),
        run_id="orphan",
    )

    assert entry is not None
    assert entry["status"] == "damaged"
    assert entry["error"] == "missing_run_meta"
    assert entry["parts"] == 1


def test_read_run_entry_malformed_json_with_segments_is_damaged(tmp_path: Path) -> None:
    tmp_root = tmp_path
    reader = _reader(tmp_root)
    run_dir_path = _run_dir(tmp_root, "product.zarr", "malformed")
    run_dir_path.mkdir(parents=True)
    (run_dir_path / "run.json").write_text("{NOT VALID JSON", encoding="utf-8")
    (run_dir_path / "events-0001.jsonl").write_text('{"event_type": "noop"}\n', encoding="utf-8")
    run_dir = StorageUri.from_local_path(run_dir_path)

    entry = reader.read_run_entry(
        product="product.zarr",
        run_dir=run_dir,
        run_uri=run_dir.to_str(),
        run_id="malformed",
    )

    assert entry is not None
    assert entry["status"] == "damaged"
    assert entry["error"] == "unreadable_run_meta"
    assert entry["parts"] == 1


@pytest.mark.parametrize(
    ("age_s", "damaged"),
    [(0, False), (119, False), (120, True), (121, True), (300, True)],
    ids=["just_written", "119s", "120s", "121s", "300s"],
)
def test_read_run_entry_empty_meta_no_segments_is_pending_then_damaged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, age_s: int, damaged: bool
) -> None:
    """A zero-byte run.json with no WAL segments is a peer's first meta write
    still in flight while it is under 120 seconds old: skip it exactly as if
    the file did not exist yet (regression for the 12-pod startup race where a
    resume guard crashed on "Expecting value: ... char 0"). From 120 seconds on,
    whatever the reader's stale threshold, no writer is still creating it and
    the run is damaged: under 120 is pending, 120 itself is not.

    The clock is frozen at a fixed instant, so the boundary rows are exact, and the
    run directory gets the opposite age from run.json (old while the file is young,
    fresh once the file is old), so only run.json's mtime can give the right answer.
    The rows below 120 seconds pass on the unfixed code."""
    now = 1_800_000_000
    monkeypatch.setattr(time, "time", lambda: float(now))
    tmp_root = tmp_path
    reader = _reader(tmp_root)
    run_dir_path = _run_dir(tmp_root, "product.zarr", "pending")
    run_dir_path.mkdir(parents=True)
    meta = run_dir_path / "run.json"
    meta.write_text("", encoding="utf-8")
    os.utime(meta, (now - age_s, now - age_s))
    dir_time = now if damaged else now - 3600
    os.utime(run_dir_path, (dir_time, dir_time))
    run_dir = StorageUri.from_local_path(run_dir_path)

    entry = reader.read_run_entry(
        product="product.zarr",
        run_dir=run_dir,
        run_uri=run_dir.to_str(),
        run_id="pending",
    )

    if damaged:
        assert entry is not None
        assert entry["status"] == "damaged"
        assert entry["parts"] == 0
    else:
        assert entry is None


def test_read_run_entry_garbage_meta_no_segments_is_damaged_not_raised(tmp_path: Path) -> None:
    """A non-empty unparseable run.json without segments is a damaged run,
    returned as an entry with a reason. The reader raises only for a storage
    error, never for the content of a record."""
    tmp_root = tmp_path
    reader = _reader(tmp_root)
    run_dir_path = _run_dir(tmp_root, "product.zarr", "garbage")
    run_dir_path.mkdir(parents=True)
    (run_dir_path / "run.json").write_text("{NOT VALID JSON", encoding="utf-8")
    run_dir = StorageUri.from_local_path(run_dir_path)

    entry = reader.read_run_entry(
        product="product.zarr",
        run_dir=run_dir,
        run_uri=run_dir.to_str(),
        run_id="garbage",
    )

    assert entry is not None
    assert entry["status"] == "damaged"
    assert entry["error"] == "unreadable_run_meta"
    assert entry["parts"] == 0
